"""Summarise GC soak runs: one directory per run, each with meta.json and gc-<pid>.jsonl.

Usage: python analyze.py <runs-root> [--out summary]

Every number comes from the saved rows. Per run and arm, over the workload window
(``workload_start`` to ``end`` in meta.json, so the idle
minute after the last step is included):

* RSS at the start and the end of the window, its growth, the least-squares slope
  in MB per hour over the window, and the peak (on Windows, private bytes too);
* full (generation 2) collections, with the median, 99th percentile and maximum
  pause of each, and their summed pause;
* summed pause of all collections, and process CPU seconds, both per 1000 turns.

Then, per platform, each metric's median and range over runs for both arms, and the
median and range of the paired difference (on minus off) within a run.
"""

from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path

MB = 1024 * 1024


def rows_for(run: Path, pid: int) -> list[dict]:
    path = run / f"gc-{pid}.jsonl"
    return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line]


def pct(values: list[float], q: float) -> float | None:
    if not values:
        return None
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


def slope_per_hour(points: list[tuple[float, float]]) -> float | None:
    if len(points) < 3:
        return None
    xs = [p[0] for p in points]
    ys = [p[1] for p in points]
    mx, my = statistics.fmean(xs), statistics.fmean(ys)
    den = sum((x - mx) ** 2 for x in xs)
    return sum((x - mx) * (y - my) for x, y in points) / den * 3600 if den else None


def arm_metrics(rows: list[dict], start: float, end: float, turns: int) -> dict:
    window = [r for r in rows if start <= r["wall"] <= end]
    if len(window) < 3:
        raise SystemExit(f"too few samples in the workload window: {len(window)}")
    first, last = window[0], window[-1]
    gen2 = [p for r in window[1:] for p in r["gen2_new"]]
    out = {
        "samples": len(window),
        "hours": round((last["wall"] - first["wall"]) / 3600, 3),
        "rss_start_mb": first["rss"] / MB,
        "rss_end_mb": last["rss"] / MB,
        "rss_growth_mb": (last["rss"] - first["rss"]) / MB,
        "rss_slope_mb_h": slope_per_hour([(r["wall"], r["rss"] / MB) for r in window]),
        "rss_peak_mb": max(r["rss"] for r in window) / MB,
        "gen2_count": last["counts"][2] - first["counts"][2],
        "gen2_pause_sum_s": last["pause_sum"][2] - first["pause_sum"][2],
        "gen2_pause_p50_ms": (pct(gen2, 0.5) or 0) * 1000 if gen2 else None,
        "gen2_pause_p99_ms": (pct(gen2, 0.99) or 0) * 1000 if gen2 else None,
        "gen2_pause_max_ms": max(gen2) * 1000 if gen2 else None,
        "all_pause_s_per_1k_turns": (sum(last["pause_sum"]) - sum(first["pause_sum"]))
        / turns
        * 1000,
        "cpu_s_per_1k_turns": (last["cpu"] - first["cpu"]) / turns * 1000,
        "threshold": last["threshold"],
        "freezes": last["freezes"],
    }
    if "private" in first:
        out["private_growth_mb"] = (last["private"] - first["private"]) / MB
        out["private_slope_mb_h"] = slope_per_hour(
            [(r["wall"], r["private"] / MB) for r in window]
        )
    return out


def gap_mb(off: list[dict], on: list[dict], lo: float, hi: float) -> float | None:
    """Median of on-minus-off RSS over samples in [lo, hi), each on sample paired
    with the off sample nearest in wall time."""
    pairs = []
    for r in on:
        if lo <= r["wall"] < hi:
            near = min(off, key=lambda o: abs(o["wall"] - r["wall"]))
            pairs.append((r["rss"] - near["rss"]) / MB)
    return statistics.median(pairs) if pairs else None


def run_metrics(run: Path) -> dict:
    meta = json.loads((run / "meta.json").read_text(encoding="utf-8"))
    start, end = meta["workload_start"], meta["end"]
    result = {"run": run.name, "platform": meta["platform"], "python": meta["python"], "arms": {}}
    for arm, info in meta["arms"].items():
        stats = info["stats"]
        result["arms"][arm] = {
            "stats": stats,
            **arm_metrics(rows_for(run, info["pid"]), start, end, max(1, stats["turns"])),
        }
    off = rows_for(run, meta["arms"]["off"]["pid"])
    on = rows_for(run, meta["arms"]["on"]["pid"])
    wend = meta["workload_end"]
    early = gap_mb(off, on, start, start + 1800)
    late = gap_mb(off, on, wend - 1800, wend)
    # Stored on the "on" arm so the platform summary reads it like any metric;
    # the "off" arm carries 0, so on-minus-off is the gap itself.
    result["arms"]["on"]["rss_gap_first_30min_mb"] = early
    result["arms"]["on"]["rss_gap_last_30min_mb"] = late
    result["arms"]["off"]["rss_gap_first_30min_mb"] = 0.0
    result["arms"]["off"]["rss_gap_last_30min_mb"] = 0.0
    return result


def spread(values: list[float]) -> dict | None:
    values = [v for v in values if v is not None]
    if not values:
        return None
    return {"median": statistics.median(values), "min": min(values), "max": max(values), "n": len(values)}


KEYS = [
    "rss_start_mb",
    "rss_end_mb",
    "rss_growth_mb",
    "rss_slope_mb_h",
    "rss_peak_mb",
    "rss_gap_first_30min_mb",
    "rss_gap_last_30min_mb",
    "private_growth_mb",
    "private_slope_mb_h",
    "gen2_count",
    "gen2_pause_sum_s",
    "gen2_pause_p50_ms",
    "gen2_pause_p99_ms",
    "gen2_pause_max_ms",
    "all_pause_s_per_1k_turns",
    "cpu_s_per_1k_turns",
]


def summarise(runs: list[dict]) -> dict:
    by_platform: dict[str, list[dict]] = {}
    for r in runs:
        by_platform.setdefault(r["platform"], []).append(r)
    summary = {}
    for plat, items in sorted(by_platform.items()):
        entry: dict = {"runs": len(items), "turns": [r["arms"]["on"]["stats"]["turns"] for r in items]}
        for key in KEYS:
            off = [r["arms"]["off"].get(key) for r in items]
            on = [r["arms"]["on"].get(key) for r in items]
            if all(v is None for v in off + on):
                continue
            diff = [b - a for a, b in zip(off, on) if a is not None and b is not None]
            entry[key] = {"off": spread(off), "on": spread(on), "on_minus_off": spread(diff)}
        summary[plat] = entry
    return summary


def fmt(s: dict | None, digits: int = 1) -> str:
    if not s:
        return "n/a"
    if s["n"] == 1:
        return f"{s['median']:.{digits}f}"
    return f"{s['median']:.{digits}f} ({s['min']:.{digits}f} to {s['max']:.{digits}f})"


def markdown(summary: dict) -> str:
    lines = []
    for plat, entry in summary.items():
        lines.append(f"### {plat}: {entry['runs']} runs, turns per run {entry['turns']}")
        lines.append("")
        lines.append("| Metric | Off | On | On minus off |")
        lines.append("|---|---|---|---|")
        for key in KEYS:
            if key in entry:
                e = entry[key]
                d = 0 if key == "gen2_count" else (2 if "per_1k" in key else 1)
                lines.append(f"| {key} | {fmt(e['off'], d)} | {fmt(e['on'], d)} | {fmt(e['on_minus_off'], d)} |")
        lines.append("")
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("root")
    ap.add_argument("--out", default="summary")
    args = ap.parse_args()
    root = Path(args.root)
    runs = [run_metrics(p.parent) for p in sorted(root.rglob("meta.json"))]
    if not runs:
        raise SystemExit(f"no meta.json under {root}")
    summary = summarise(runs)
    Path(f"{args.out}.json").write_text(json.dumps({"runs": runs, "summary": summary}, indent=2))
    Path(f"{args.out}.md").write_text(markdown(summary))
    print(markdown(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
