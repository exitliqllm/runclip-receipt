# runclip-receipt

Keep the beginning and end of a noisy command's stdout and stderr, and tell whether the capture reached EOF on both streams. A zero child exit, a timeout, and an unfinished capture are different facts.

Requires POSIX and Python 3.8+; no dependencies. From a checkout:

```sh
python3 runclip.py --output example --limit 4096 --timeout 10 -- python3 -c 'print("hello")'
cat example/receipt.json
```

The output directory must be new and its parent must exist. The command receives no stdin and is invoked directly, without a shell. Run only commands you trust: this is not a sandbox. The wrapper does not record argv or the environment, but captured bytes can contain secrets. Treat the directory as private and do not replay untrusted bytes directly into a terminal.

## Files and status

`receipt.json` is published with `status: running` before launch and atomically replaced on finalization. Do not use the binary files as finalized evidence while the receipt says `running`. A crash or a signal that kills the wrapper can leave that initial receipt in place. Atomic replacement is not a guarantee against power loss.

For each stream, the finalized receipt lists its `.bin` filename, bytes observed, bytes kept at the head and tail, bytes omitted between them, and whether EOF was observed. There is no inserted separator: split the file at `head_bytes` if `omitted_bytes` is positive. `--limit` applies separately to each stream (default 65,536); an odd limit gives the head the extra byte. A zero limit counts bytes without retaining them. `complete: true` is about reaching both EOFs, not retaining every byte or the child succeeding. For an incomplete stream, byte counts only describe what the wrapper observed.

| Status | Meaning | CLI exit |
| --- | --- | --- |
| `exited` | Direct child reaped and both streams reached EOF | Child exit code, or 128 plus signal number |
| `timed_out` | The wrapper hit its timeout with the direct child still running and sent SIGKILL to its process group if it still existed | 124 |
| `incomplete` | Direct child exited, but at least one pipe did not reach EOF within `--drain` (default 1 second) | 125 |
| `interrupted` | Keyboard interrupt caught during launch or capture | 130 |
| `launch_error` | Child could not be started | 127 |
| `capture_error` | An I/O error occurred during capture | 125 |
| `running` | No finalized receipt was published | No receipt-based exit conclusion |

Use the JSON `status` to disambiguate exit codes (a child can itself exit with 124 or 125). `returncode` is the direct child's code or negative signal number if known; otherwise it is `null`. Wrapper file errors return 125 and can leave an unfinished receipt. Processes that leave the child's group are not killed by the wrapper's timeout; the drain window bounds how long the wrapper waits for pipes left open by descendants after the direct child exits or after a timeout.

## Test

```sh
python3 -m unittest discover -s tests -v
```
