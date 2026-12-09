"""Soak two real gateways side by side, GC warm freeze off and on, under one workload.

Both gateways are started from this checkout through the test harness
(``kiro_crew.testing.harness.spawn_feature_gateway``) with the packaged fake ACP
backend as the agent binary, so no model or network is involved. One has
``KIROCREW_GC_WARM_FREEZE=0``, the other ``=1``; nothing else differs. They run on
the same machine at the same time, so machine noise lands on both arms.

One seeded plan of steps drives both. A step opens a chat, sends a turn to an
open chat and waits for its reply, closes a chat, or reads the chat list and the
status the way an open Dashboard does. The two driver threads meet at a barrier
every few steps and stop at the same step, so both gateways do the same work.

``sitecustomize.py`` in this directory does the measuring inside each gateway.
This script writes ``meta.json`` (pids, arms, start and end wall times, what ran)
next to the gateways' ``gc-<pid>.jsonl`` files. ``analyze.py`` reads them.
"""

from __future__ import annotations

import argparse
import contextlib
import http.cookiejar
import json
import os
import platform
import random
import shutil
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Iterator

HERE = Path(__file__).resolve().parent
WORDS = (
    "gateway session memory freeze collector dashboard tab worker review build test "
    "cron reply prompt tool result branch commit merge chat history object cycle"
).split()


class Client:
    def __init__(self, port: int, token: str) -> None:
        self.port = port
        jar = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(jar))
        with self.opener.open(f"http://localhost:{port}/api/status?token={token}", timeout=30):
            pass

    def call(self, method: str, path: str, body: dict | None = None, timeout: float = 60) -> Any:
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(f"http://localhost:{self.port}{path}", data=data, method=method)
        if data is not None:
            req.add_header("Content-Type", "application/json")
        with self.opener.open(req, timeout=timeout) as resp:
            raw = resp.read()
        return json.loads(raw) if raw else {}


def wait_ready(client: Client, secs: float = 120) -> None:
    deadline = time.monotonic() + secs
    while True:
        try:
            client.call("GET", "/api/memory/stats?store=default")
            return
        except urllib.error.HTTPError as exc:
            if exc.code not in (409, 503) or time.monotonic() > deadline:
                raise
        time.sleep(0.5)


def plan(seed: int, pool_min: int, pool_max: int, restored: int) -> Iterator[tuple]:
    """An endless, seeded sequence of steps. Slots are named by their open order.

    Slots ``0 .. restored-1`` are the chats the gateway restored at boot; they are
    in the pool from the first step and get closed like any other.
    """
    rng = random.Random(seed)
    pool: list[int] = list(range(restored))
    opened = restored
    while True:
        r = rng.random()
        if len(pool) < pool_min or (r < 0.10 and len(pool) < pool_max):
            pool.append(opened)
            yield ("open", opened)
            opened += 1
        elif r < 0.20 and len(pool) > pool_min:
            victim = pool.pop(rng.randrange(len(pool)))
            yield ("close", victim)
        elif r < 0.30:
            yield ("poll",)
        else:
            size = rng.randint(200, 6000)
            words = []
            while sum(len(w) + 1 for w in words) < size:
                words.append(rng.choice(WORDS))
            yield ("turn", rng.choice(pool), " ".join(words))


class Arm:
    def __init__(self, name: str, client: Client) -> None:
        self.name = name
        self.client = client
        self.slots: dict[int, str] = {}
        self.replies: dict[int, int] = {}
        self.stats = {"steps": 0, "opened": 0, "closed": 0, "turns": 0, "polls": 0, "errors": 0}
        self.latency: list[float] = []
        self.error_samples: list[str] = []

    def _assistant_count(self, key: str) -> int:
        detail = self.client.call("GET", f"/api/chat/slots/{key}")
        return sum(
            1
            for m in detail.get("messages", [])
            if m.get("role") == "assistant" and str(m.get("content", "")).strip()
        )

    def step(self, op: tuple) -> None:
        try:
            if op[0] == "open":
                self.slots[op[1]] = self.client.call("POST", "/api/chat/slots", {})["key"]
                self.replies[op[1]] = 0
                self.stats["opened"] += 1
            elif op[0] == "close":
                key = self.slots.pop(op[1], None)
                if key:
                    self.client.call("DELETE", f"/api/chat/slots/{key}")
                    self.stats["closed"] += 1
            elif op[0] == "poll":
                self.client.call("GET", "/api/chat/slots")
                self.client.call("GET", "/api/status")
                self.stats["polls"] += 1
            else:
                idx, text = op[1], op[2]
                key = self.slots[idx]
                want = self.replies[idx] + 1
                t0 = time.perf_counter()
                self.client.call("POST", "/api/chat?ws=1", {"message": text, "slot": key})
                deadline = time.monotonic() + 120
                while self._assistant_count(key) < want:
                    if time.monotonic() > deadline:
                        raise TimeoutError(f"no reply {want} in {key}")
                    time.sleep(0.2)
                self.replies[idx] = want
                self.latency.append(time.perf_counter() - t0)
                self.stats["turns"] += 1
        except Exception as exc:  # recorded, never hidden: analyze.py reports the count
            self.stats["errors"] += 1
            if len(self.error_samples) < 20:
                self.error_samples.append(f"{op[0]}: {exc!r}"[:300])
        self.stats["steps"] += 1


def drive(
    arms: list[Arm], seed: int, minutes: float, pool: tuple[int, int], batch: int, restored: int
) -> None:
    deadline = time.monotonic() + minutes * 60
    stop = threading.Event()

    def action() -> None:
        if time.monotonic() >= deadline:
            stop.set()

    barrier = threading.Barrier(len(arms), action=action)

    def run(arm: Arm) -> None:
        steps = plan(seed, *pool, restored)
        while True:
            for _ in range(batch):
                arm.step(next(steps))
            barrier.wait()
            if stop.is_set():
                return

    threads = [threading.Thread(target=run, args=(a,), name=f"drive-{a.name}") for a in arms]
    for t in threads:
        t.start()
    for t in threads:
        t.join()


def slot_keys(client: Client) -> list[str]:
    body = client.call("GET", "/api/chat/slots")
    items = body if isinstance(body, list) else body.get("slots", [])
    return sorted(str(i.get("key")) for i in items if isinstance(i, dict) and i.get("key"))


_SKIP = shutil.ignore_patterns("*.lock", "*.pid", "*.sock", "*-journal", "*.tmp")


def prepare_home(spawn: Any, template: Path, chats: int, turns: int) -> int:
    """Boot one gateway, open ``chats`` chats with ``turns`` turns each, keep its home.

    Both arms then boot from a copy of that home, so each restores the same chats
    at boot. That is what the warm freeze is for: it freezes the restored tabs, and
    the workload later closes them, which is where a frozen cycle would leak.
    """
    os.environ["KIROCREW_GC_WARM_FREEZE"] = "0"
    with spawn(fixture="minimal", approval="reads") as handle:
        arm = Arm("prep", Client(handle.port, handle.token))
        wait_ready(arm.client)
        rng = random.Random(0)
        for i in range(chats):
            arm.step(("open", i))
            for _ in range(turns):
                arm.step(("turn", i, " ".join(rng.choice(WORDS) for _ in range(300))))
        time.sleep(10)
        shutil.copytree(handle.home, template, ignore=_SKIP, dirs_exist_ok=True)
        if arm.stats["errors"]:
            raise SystemExit(f"prep gateway errors: {arm.error_samples}")
    os.environ.pop("KIROCREW_GC_WARM_FREEZE", None)
    return chats


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", required=True)
    ap.add_argument("--minutes", type=float, default=120)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--first", choices=("off", "on"), default="off")
    ap.add_argument("--pool-min", type=int, default=6)
    ap.add_argument("--pool-max", type=int, default=16)
    ap.add_argument("--batch", type=int, default=20)
    ap.add_argument("--interval", type=float, default=15)
    ap.add_argument("--settle", type=float, default=60, help="idle seconds sampled before and after")
    ap.add_argument("--restored", type=int, default=40, help="chats each gateway restores at boot")
    ap.add_argument("--restored-turns", type=int, default=3)
    args = ap.parse_args()

    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=True)
    os.environ["KC_GCSOAK_DIR"] = str(out)
    os.environ["KC_GCSOAK_INTERVAL"] = str(args.interval)
    os.environ["PYTHONPATH"] = str(HERE) + os.pathsep + os.environ.get("PYTHONPATH", "")

    from kiro_crew.testing.harness import fake_acp_backend_launcher, spawn_feature_gateway

    order = ["0", "1"] if args.first == "off" else ["1", "0"]
    meta: dict[str, Any] = {
        "platform": sys.platform,
        "machine": platform.machine(),
        "python": sys.version.split()[0],
        "cpus": os.cpu_count(),
        "args": vars(args),
        "arms": {},
    }
    with tempfile.TemporaryDirectory(prefix="kc-soak-bin-") as bindir, contextlib.ExitStack() as stack:
        os.environ["KIROCREW_KIRO_BIN"] = str(fake_acp_backend_launcher(Path(bindir)))
        template = Path(bindir) / "home-template"
        if args.restored:
            prepare_home(spawn_feature_gateway, template, args.restored, args.restored_turns)

        def restore(env: dict[str, str], _cwd: Path) -> None:
            shutil.copytree(template, env["KIROCREW_HOME"], dirs_exist_ok=True)

        arms: list[Arm] = []
        for value in order:
            os.environ["KIROCREW_GC_WARM_FREEZE"] = value
            handle = stack.enter_context(
                spawn_feature_gateway(
                    fixture="minimal",
                    approval="reads",
                    before_spawn=restore if args.restored else None,
                )
            )
            client = Client(handle.port, handle.token)
            wait_ready(client)
            name = "off" if value == "0" else "on"
            arm = Arm(name, client)
            keys = slot_keys(client)
            meta["arms"][name] = {"pid": handle.proc.pid, "restored": len(keys)}
            for i, key in enumerate(keys[: args.restored]):
                arm.slots[i] = key
                arm.replies[i] = arm._assistant_count(key)
            arms.append(arm)
        counts = {a.name: len(a.slots) for a in arms}
        if args.restored and set(counts.values()) != {args.restored}:
            raise SystemExit(f"restored chats differ from {args.restored}: {counts}")
        os.environ.pop("KIROCREW_GC_WARM_FREEZE", None)
        time.sleep(args.settle)
        meta["workload_start"] = time.time()
        drive(
            arms, args.seed, args.minutes, (args.pool_min, args.pool_max), args.batch, args.restored
        )
        meta["workload_end"] = time.time()
        time.sleep(args.settle)
        meta["end"] = time.time()
        for arm in arms:
            lat = sorted(arm.latency)
            meta["arms"][arm.name].update(
                stats=arm.stats,
                errors=arm.error_samples,
                turn_latency_p50=lat[len(lat) // 2] if lat else None,
                turn_latency_p99=lat[int(len(lat) * 0.99)] if lat else None,
            )
        (out / "meta.json").write_text(json.dumps(meta, indent=2), encoding="utf-8")
    print(json.dumps({a: meta["arms"][a]["stats"] for a in meta["arms"]}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
