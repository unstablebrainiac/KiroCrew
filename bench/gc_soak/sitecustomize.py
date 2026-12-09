"""Measurement hook for the GC warm-freeze soak (bench/gc_soak/soak.py).

Imported by every Python process that has this directory on ``PYTHONPATH`` and
``KC_GCSOAK_DIR`` set. It changes no behaviour: it only times the collector and
samples memory. Only the gateway process keeps it; any other process (the fake
ACP backend, seed helpers) removes its callback once it sees it is not the gateway.

Every ``KC_GCSOAK_INTERVAL`` seconds the gateway appends one JSON line to
``<KC_GCSOAK_DIR>/gc-<pid>.jsonl`` with cumulative counters, so a lost line loses
no data: per generation, the number of collections, their summed and maximum
pause, and the objects they collected; process CPU seconds; RSS (and private
bytes on Windows); the collector thresholds; and the times ``gc.freeze`` ran.
"""

from __future__ import annotations

import gc
import json
import os
import sys
import threading
import time

_DIR = os.environ.get("KC_GCSOAK_DIR")


def _install() -> None:
    interval = float(os.environ.get("KC_GCSOAK_INTERVAL", "15"))
    counts = [0, 0, 0]
    pause_sum = [0.0, 0.0, 0.0]
    pause_max = [0.0, 0.0, 0.0]
    collected = [0, 0, 0]
    # Pauses of a full collection, kept whole so percentiles can be computed later.
    gen2_pauses: list[float] = []
    started: list[float] = [0.0]
    freezes: list[float] = []
    t0 = time.monotonic()

    launched = [False]

    def callback(phase: str, info: dict) -> None:
        if phase == "start":
            started[0] = time.perf_counter()
            return
        if not launched[0] and time.monotonic() - t0 > 20:
            # The sampler thread starts here, 20 s in, and not at import: the gateway
            # caps glibc malloc arenas at boot and warns when other threads already
            # run, so a thread started at import would change what is measured.
            launched[0] = True
            threading.Thread(target=sampler, name="gc-soak-sampler", daemon=True).start()
        dur = time.perf_counter() - started[0]
        gen = info.get("generation", 0)
        counts[gen] += 1
        pause_sum[gen] += dur
        if dur > pause_max[gen]:
            pause_max[gen] = dur
        collected[gen] += info.get("collected", 0)
        if gen == 2:
            gen2_pauses.append(dur)

    gc.callbacks.append(callback)

    real_freeze = gc.freeze

    def freeze() -> None:
        freezes.append(round(time.monotonic() - t0, 3))
        real_freeze()

    gc.freeze = freeze  # type: ignore[assignment]

    try:
        import psutil  # type: ignore[import-not-found]

        proc = psutil.Process()
    except Exception:
        proc = None

    def memory() -> dict:
        if proc is not None:
            info = proc.memory_info()
            out = {"rss": info.rss}
            private = getattr(info, "private", None)
            if private is not None:
                out["private"] = private
            return out
        with open("/proc/self/statm") as fh:
            pages = int(fh.read().split()[1])
        return {"rss": pages * os.sysconf("SC_PAGE_SIZE")}

    def is_gateway() -> bool:
        return "gateway" in sys.argv

    def sampler() -> None:
        if not is_gateway():
            gc.callbacks.remove(callback)
            gc.freeze = real_freeze  # type: ignore[assignment]
            return
        path = os.path.join(_DIR, f"gc-{os.getpid()}.jsonl")
        sent_pauses = 0
        while True:
            row = {
                "t": round(time.monotonic() - t0, 3),
                "wall": time.time(),
                "arm": os.environ.get("KIROCREW_GC_WARM_FREEZE", ""),
                "platform": sys.platform,
                "python": sys.version.split()[0],
                "counts": list(counts),
                "pause_sum": [round(x, 6) for x in pause_sum],
                "pause_max": [round(x, 6) for x in pause_max],
                "collected": list(collected),
                "gen2_new": [round(x, 6) for x in gen2_pauses[sent_pauses:]],
                "cpu": round(time.process_time(), 3),
                "threshold": list(gc.get_threshold()),
                "freezes": list(freezes),
                **memory(),
            }
            sent_pauses = len(gen2_pauses)
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(row) + "\n")
            time.sleep(interval)


if _DIR:
    _install()
