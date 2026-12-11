"""Capture bounded binary stdout/stderr with a local JSON receipt (POSIX)."""

import argparse
import json
import math
import os
from pathlib import Path
import selectors
import signal
import subprocess
import sys
import time


class Clip:
    def __init__(self, limit):
        self.head_limit = (limit + 1) // 2
        self.tail_limit = limit // 2
        self.head = bytearray()
        self.tail = bytearray()
        self.total = 0
        self.eof = False

    def add(self, data):
        self.total += len(data)
        take = min(len(data), self.head_limit - len(self.head))
        self.head.extend(data[:take])
        if self.tail_limit:
            if len(data) - take >= self.tail_limit:
                self.tail[:] = data[-self.tail_limit:]
            else:
                self.tail.extend(data[take:])
                excess = len(self.tail) - self.tail_limit
                if excess > 0:
                    del self.tail[:excess]

    def save(self, directory, name):
        path = directory / (name + ".bin")
        with path.open("xb") as target:
            target.write(self.head)
            target.write(self.tail)
        return {
            "file": path.name,
            "eof": self.eof,
            "observed_bytes": self.total,
            "head_bytes": len(self.head),
            "tail_bytes": len(self.tail),
            "omitted_bytes": self.total - len(self.head) - len(self.tail),
        }


def write_receipt(directory, receipt):
    pending = directory / "receipt.tmp"
    with pending.open("x", encoding="utf-8") as target:
        json.dump(receipt, target, indent=2, sort_keys=True)
        target.write("\n")
    pending.replace(directory / "receipt.json")


def stop_group(process):
    try:
        os.killpg(process.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass


def capture(process, clips, timeout, drain):
    deadline = time.monotonic() + timeout if timeout is not None else math.inf
    drain_until = math.inf
    status = "exited"
    with selectors.DefaultSelector() as selector:
        for name, pipe in (("stdout", process.stdout), ("stderr", process.stderr)):
            os.set_blocking(pipe.fileno(), False)
            selector.register(pipe, selectors.EVENT_READ, clips[name])
        while True:
            now = time.monotonic()
            live = process.poll() is None
            if not live and not selector.get_map():
                return status
            if live and now >= deadline:
                stop_group(process)
                status = "timed_out"
                deadline = math.inf
                drain_until = now + drain
            if not live and math.isinf(drain_until):
                drain_until = now + drain
            if now >= drain_until:
                return "incomplete" if status == "exited" else status
            next_event = min(now + 0.05, drain_until, deadline if live else math.inf)
            wait = max(0, next_event - now)
            if not selector.get_map():
                time.sleep(wait)
                continue
            for key, _ in selector.select(wait):
                try:
                    data = os.read(key.fd, 65536)
                except BlockingIOError:
                    continue
                if data:
                    key.data.add(data)
                else:
                    key.data.eof = True
                    selector.unregister(key.fileobj)


def positive_seconds(value):
    try:
        seconds = float(value)
    except ValueError:
        raise argparse.ArgumentTypeError("expected a finite positive number") from None
    if not math.isfinite(seconds) or seconds <= 0:
        raise argparse.ArgumentTypeError("expected a finite positive number")
    return seconds


def main(argv=None):
    parser = argparse.ArgumentParser(usage="%(prog)s --output DIR [options] -- COMMAND [ARG ...]")
    parser.add_argument("--output", type=Path, required=True, help="new directory for capture files")
    parser.add_argument("--limit", type=int, default=65536, help="bytes retained per stream (default: 65536)")
    parser.add_argument("--timeout", type=positive_seconds, help="seconds before killing the child process group")
    parser.add_argument("--drain", type=positive_seconds, default=1.0, help="seconds to drain after direct child exit (default: 1)")
    argv = list(sys.argv[1:] if argv is None else argv)
    if argv in (["-h"], ["--help"]):
        parser.parse_args(argv)
    if "--" not in argv:
        parser.error("separate wrapper options and command with --")
    separator = argv.index("--")
    args = parser.parse_args(argv[:separator])
    command = argv[separator + 1:]
    if not command:
        parser.error("missing command after --")
    if args.limit < 0:
        parser.error("--limit must be nonnegative")
    if os.name != "posix":
        parser.error("POSIX is required")

    started = time.monotonic()
    receipt = {"schema_version": 1, "status": "running", "complete": False,
               "returncode": None, "streams": None, "elapsed_seconds": None,
               "limit_per_stream": args.limit, "timeout_seconds": args.timeout,
               "drain_seconds": args.drain}
    try:
        args.output.mkdir(mode=0o700)
        write_receipt(args.output, receipt)
    except OSError as error:
        print(f"runclip: cannot initialize capture: {error}", file=sys.stderr)
        return 125

    clips = {name: Clip(args.limit) for name in ("stdout", "stderr")}
    process = None
    try:
        process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, start_new_session=True)
        status = capture(process, clips, args.timeout, args.drain)
    except KeyboardInterrupt:
        status = "interrupted"
    except (OSError, ValueError) as error:
        status = "launch_error" if process is None else "capture_error"
        receipt["error_type"] = type(error).__name__
        receipt["errno"] = getattr(error, "errno", None)
    try:
        if process is not None:
            if process.poll() is None:
                if status != "timed_out":
                    stop_group(process)
                try:
                    process.wait(timeout=args.drain)
                except subprocess.TimeoutExpired:
                    pass
            receipt["returncode"] = process.returncode
            process.stdout.close()
            process.stderr.close()
        receipt.update(
            status=status,
            complete=status == "exited" and all(clip.eof for clip in clips.values()),
            elapsed_seconds=round(time.monotonic() - started, 6),
            streams={name: clip.save(args.output, name) for name, clip in clips.items()},
        )
        write_receipt(args.output, receipt)
    except OSError as error:
        print(f"runclip: cannot finalize capture: {error}", file=sys.stderr)
        return 125
    if status == "exited":
        code = receipt["returncode"]
        return code if code >= 0 else 128 - code
    return {"timed_out": 124, "interrupted": 130, "launch_error": 127}.get(status, 125)


if __name__ == "__main__":
    sys.exit(main())
