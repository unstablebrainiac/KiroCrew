"""Run masked spawns with the home on the mapped share, one per share state.

Usage: python run.py <side> <mode file> <scenario>...
A scenario is [unc:]<relay mode>@<seconds to wait>, for example blackhole@90 or
delay:0.5@90. With unc: the home is spelled as the share's UNC path, not the drive letter.
"""

import os
import queue
import subprocess
import sys
import threading
import time

SIDE, MODE_FILE, SCENARIOS = sys.argv[1], sys.argv[2], sys.argv[3:]
HERE = os.path.dirname(os.path.abspath(__file__))
HOME = r"Z:\home"
SERVER = os.environ.get("KCPROOF_SERVER", "kcproof.test")
UNC_HOME = "\\\\" + SERVER + r"\kcproof\home"


def env_for(home: str) -> dict:
    return dict(os.environ, USERPROFILE=home, HOME=home, KIROCREW_HOME=home + r"\.kiro\crew")


ENV = env_for(HOME)


def log(message: str) -> None:
    print(f"{time.strftime('%H:%M:%S')} [{SIDE}] {message}", flush=True)


def set_mode(mode: str) -> None:
    with open(MODE_FILE, "w", encoding="ascii") as handle:
        handle.write(mode)
    log(f"share state -> {mode}")


def share_answers(within: float) -> bool:
    probe = [sys.executable, "-c", f"import os; print(len(os.listdir({HOME!r})))"]
    try:
        subprocess.run(probe, capture_output=True, timeout=within, check=True)
        return True
    except (subprocess.TimeoutExpired, subprocess.CalledProcessError):
        return False


def wait_for_share() -> None:
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        if share_answers(15):
            log("share answers again")
            return
        time.sleep(2)
    log("share did not answer again within 180s")


def kill_tree(proc: subprocess.Popen) -> None:
    subprocess.run(["taskkill", "/T", "/F", "/PID", str(proc.pid)], capture_output=True)


def reader(proc: subprocess.Popen, lines: queue.Queue) -> None:
    for line in proc.stdout:
        lines.put(line.rstrip("\n"))
    lines.put(None)


def volume_probe() -> None:
    code = (
        "import time\n"
        "from kiro_crew import platform_compat\n"
        f"for p in (r'Z:\\home', r'{UNC_HOME}'):\n"
        "    t = time.monotonic(); v = platform_compat.path_volume_is_remote(p)\n"
        "    print(f'path_volume_is_remote({p}) = {v} in {time.monotonic() - t:.3f}s', flush=True)\n"
    )
    try:
        out = subprocess.run(
            [sys.executable, "-c", code], capture_output=True, text=True, timeout=60, env=ENV
        )
        for line in out.stdout.splitlines():
            log(line)
    except subprocess.TimeoutExpired:
        log("path_volume_is_remote probe did not return within 60s")


def scenario(mode: str, wait: float, home: str) -> None:
    set_mode("forward")
    wait_for_share()
    proc = subprocess.Popen(
        [sys.executable, os.path.join(HERE, "spawn.py")],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        env=env_for(home),
    )
    lines: queue.Queue = queue.Queue()
    threading.Thread(target=reader, args=(proc, lines), daemon=True).start()
    while True:
        line = lines.get(timeout=300)
        if line is None:
            log("spawn process ended before READY")
            return
        log(f"spawn: {line}")
        if line == "READY":
            break
    set_mode(mode)
    if mode == "blackhole":
        volume_probe()
    log(f"masked spawn starts, share state {mode}")
    proc.stdin.write("go\n")
    proc.stdin.flush()
    started = time.monotonic()
    while True:
        left = wait - (time.monotonic() - started)
        if left <= 0:
            log(f"OUTCOME no result after {wait:.0f}s: the masked spawn is still waiting on the share")
            kill_tree(proc)
            break
        try:
            line = lines.get(timeout=left)
        except queue.Empty:
            continue
        if line is None:
            log(f"OUTCOME spawn process exited after {time.monotonic() - started:.1f}s")
            break
        log(f"spawn: {line}")
    proc.wait(timeout=60)
    set_mode("forward")
    wait_for_share()


if not share_answers(15):
    log(f"{HOME} does not answer before any scenario; stopping")
    sys.exit(3)

for item in SCENARIOS:
    relay_mode, _, seconds = item.rpartition("@")
    home = HOME
    if relay_mode.startswith("unc:"):
        relay_mode, home = relay_mode[len("unc:") :], UNC_HOME
    log(f"=== scenario {relay_mode}, home {home}, waiting up to {seconds}s ===")
    scenario(relay_mode, float(seconds), home)
