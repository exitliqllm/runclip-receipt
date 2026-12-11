import json
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest

from runclip import Clip

SCRIPT = Path(__file__).resolve().parents[1] / "runclip.py"


class ClipTests(unittest.TestCase):
    def test_chunk_independent(self):
        data = bytes(range(30))
        for limit in range(34):
            for width in (1, 2, 7, 30):
                with self.subTest(limit=limit, width=width):
                    clip = Clip(limit)
                    for i in range(0, len(data), width):
                        clip.add(data[i:i + width])
                    retained = bytes(clip.head + clip.tail)
                    if limit >= len(data):
                        self.assertEqual(retained, data)
                    else:
                        self.assertEqual(retained, data[:(limit + 1) // 2] + data[len(data) - limit // 2:])
                    self.assertEqual(clip.total, len(data))


class CliTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.output = Path(tmp.name) / "record"

    def run_command(self, command, *options):
        return subprocess.run([sys.executable, str(SCRIPT), "--output", self.output,
                               *options, "--", *command], capture_output=True, timeout=8)

    def run_python(self, program, *options):
        return self.run_command([sys.executable, "-c", program], *options)

    def receipt(self):
        return json.loads((self.output / "receipt.json").read_text())

    def test_both_streams_binary_large_and_nonzero(self):
        child = "import os; os.write(1, b'A'+b'\\0'*150000+b'Z'); os.write(2,b'B'+b'\\xff'*150000+b'Y'); raise SystemExit(7)"
        result = self.run_python(child, "--limit", "5")
        self.assertEqual(result.returncode, 7, result.stderr)
        receipt = self.receipt()
        self.assertEqual(receipt["status"], "exited")
        self.assertTrue(receipt["complete"])
        self.assertEqual(receipt["returncode"], 7)
        for stream, expected in (("stdout", b"A\0\0\0Z"), ("stderr", b"B\xff\xff\xffY")):
            stats = receipt["streams"][stream]
            self.assertEqual((self.output / stats["file"]).read_bytes(), expected)
            self.assertEqual((stats["head_bytes"], stats["tail_bytes"]), (3, 2))
            self.assertEqual(stats["observed_bytes"], 150002)
            self.assertEqual(stats["omitted_bytes"], 149997)
            self.assertTrue(stats["eof"])

    def test_timeout_preserves_partial_output(self):
        result = self.run_python("import os,time; os.write(2,b'partial'); time.sleep(20)", "--timeout", "0.75")
        self.assertEqual(result.returncode, 124, result.stderr)
        receipt = self.receipt()
        self.assertEqual(receipt["status"], "timed_out")
        self.assertFalse(receipt["complete"])
        self.assertEqual(receipt["returncode"], -signal.SIGKILL)
        self.assertEqual((self.output / "stderr.bin").read_bytes(), b"partial")

    def test_descendant_keeps_stdout_open(self):
        child = "import os,time; pid=os.fork(); time.sleep(1) if pid==0 else os.write(1,b'parent'); os._exit(0)"
        result = self.run_python(child, "--drain", "0.1")
        self.assertEqual(result.returncode, 125, result.stderr)
        receipt = self.receipt()
        self.assertEqual(receipt["status"], "incomplete")
        self.assertFalse(receipt["complete"])
        self.assertEqual(receipt["returncode"], 0)
        self.assertFalse(receipt["streams"]["stdout"]["eof"])
        self.assertEqual((self.output / "stdout.bin").read_bytes(), b"parent")

    def test_descendant_finishes_both_streams_after_direct_child_exits(self):
        # Reparenting, rather than a guessed sleep, orders the final writes
        # after the direct child's exit. Both inherited pipes stay open until then.
        program = """
import os
import time
parent = os.getpid()
if os.fork():
    os.write(1, b'out:')
    os.write(2, b'err:')
    os._exit(0)
deadline = time.monotonic() + 2
while os.getppid() == parent and time.monotonic() < deadline:
    time.sleep(0.001)
if os.getppid() == parent:
    os._exit(1)
os.write(1, bytes(range(256)))
os.write(2, b'\\x00\\xff')
os._exit(0)
"""
        result = self.run_python(program, "--limit", "7", "--drain", "3")
        self.assertEqual(result.returncode, 0, result.stderr)
        receipt = self.receipt()
        self.assertEqual(receipt["status"], "exited")
        self.assertEqual(receipt["returncode"], 0)
        self.assertTrue(receipt["complete"])
        for stream, expected, file_data, head, tail in (
            ("stdout", b"out:" + bytes(range(256)), b"out:\xfd\xfe\xff", 4, 3),
            ("stderr", b"err:\x00\xff", b"err:\x00\xff", 4, 2),
        ):
            with self.subTest(stream=stream):
                self.assertEqual(receipt["streams"][stream], {
                    "file": stream + ".bin", "eof": True,
                    "observed_bytes": len(expected), "head_bytes": head,
                    "tail_bytes": tail, "omitted_bytes": len(expected) - len(file_data),
                })
                self.assertEqual((self.output / (stream + ".bin")).read_bytes(), file_data)

    def test_signal_exit_is_distinct_from_timeout(self):
        result = self.run_python("import os, signal; os.kill(os.getpid(), signal.SIGTERM)")
        self.assertEqual(result.returncode, 128 + signal.SIGTERM, result.stderr)
        receipt = self.receipt()
        self.assertEqual(receipt["status"], "exited")
        self.assertTrue(receipt["complete"])
        self.assertEqual(receipt["returncode"], -signal.SIGTERM)

    def test_killed_wrapper_does_not_claim_completion(self):
        ready = self.output.parent / "ready"
        program = "from pathlib import Path; import sys,time; Path(sys.argv[1]).touch(); time.sleep(2)"
        with subprocess.Popen([sys.executable, str(SCRIPT), "--output", self.output,
                               "--", sys.executable, "-c", program, ready]) as wrapper:
            try:
                deadline = time.monotonic() + 5
                while not ready.exists():
                    self.assertIsNone(wrapper.poll())
                    self.assertLess(time.monotonic(), deadline)
                    time.sleep(0.01)
                wrapper.kill()
                self.assertEqual(wrapper.wait(timeout=5), -signal.SIGKILL)
                receipt = self.receipt()
                self.assertEqual(receipt["status"], "running")
                self.assertFalse(receipt["complete"])
                self.assertIsNone(receipt["streams"])
            finally:
                if wrapper.poll() is None:
                    wrapper.kill()

    def test_launch_failure(self):
        result = self.run_command([str(self.output / "nonexistent")])
        self.assertEqual(result.returncode, 127, result.stderr)
        receipt = self.receipt()
        self.assertEqual(receipt["status"], "launch_error")
        self.assertFalse(receipt["complete"])
        self.assertIsNone(receipt["returncode"])
        self.assertEqual(receipt["error_type"], "FileNotFoundError")

    def test_existing_output_is_not_overwritten(self):
        self.output.mkdir()
        marker = self.output / "receipt.json"
        marker.write_text("existing")
        result = self.run_python("raise SystemExit(99)")
        self.assertEqual(result.returncode, 125)
        self.assertEqual(marker.read_text(), "existing")

    def test_zero_retention_counts_bytes(self):
        result = self.run_python("print('hello')", "--limit", "0")
        self.assertEqual(result.returncode, 0, result.stderr)
        stats = self.receipt()["streams"]["stdout"]
        self.assertEqual(stats["omitted_bytes"], 6)
        self.assertEqual((self.output / "stdout.bin").stat().st_size, 0)
