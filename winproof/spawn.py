"""One masked spawn, timed from the moment the share's state is set.

Imports and resolves nothing under the home before READY, so a hang after "go" is the
masked spawn's own. The orchestrator sets the share's state, then writes a line to stdin.
"""

import os
import subprocess
import sys
import time

from kiro_crew import platform_compat, sandbox_windows
from kiro_crew.sandbox_seals import SandboxCeilingUnsealable

home = os.path.expanduser("~")
print(f"home={home} path_volume_is_remote={platform_compat.path_volume_is_remote(home)}", flush=True)
print("READY", flush=True)
sys.stdin.readline()

started = time.monotonic()


def elapsed() -> str:
    return f"{time.monotonic() - started:.1f}s"


try:
    argv, _plan = sandbox_windows.mask_argv(
        [sys.executable, "-c", "print('child started')"],
        mode="auto",
        hidden=[os.path.join(home, ".aws")],
        state=(),
    )
    print(f"RESULT mask_argv returned the launcher argv after {elapsed()}", flush=True)
    run = subprocess.run(argv, capture_output=True, text=True, timeout=120)
    print(
        f"RESULT session exit={run.returncode} stdout={run.stdout.strip()!r} "
        f"stderr={run.stderr.strip()[-300:]!r} after {elapsed()}",
        flush=True,
    )
except SandboxCeilingUnsealable as exc:
    print(f"RESULT refused with SandboxCeilingUnsealable after {elapsed()}: {exc}", flush=True)
except Exception as exc:  # noqa: BLE001 -- every outcome is reported
    print(f"RESULT {type(exc).__name__} after {elapsed()}: {exc}", flush=True)
