#!/usr/bin/env python3
"""Causal 5-second Arcus HYPE price response to external BBO changes.

Uses only local receive time for alignment. A signal needs an external quote
observed by that time; future Arcus mids are used only as evaluation labels.
No public price path implies our queue would have filled.
"""

from __future__ import annotations

import argparse
import bisect
import json
from collections import defaultdict
from pathlib import Path
from statistics import mean, median


def load(path: Path) -> dict[str, list[tuple[int, float]]]:
    series: dict[str, list[tuple[int, float]]] = defaultdict(list)
    for line in path.open(encoding="utf-8-sig"):
        row = json.loads(line)
        if row.get("kind") != "BBO":
            continue
        bid, ask = float(row["bid"]), float(row["ask"])
        if 0 < bid < ask:
            series[row["venue"]].append((int(row["received_at_epoch_ns"]), (bid + ask) / 2))
    return {venue: sorted(rows) for venue, rows in series.items()}


def snapshots(series: dict[str, list[tuple[int, float]]], max_age_ns: int = 2_000_000_000):
    venues = ("arcus", "binance_usdm", "hyperliquid")
    if any(not series.get(venue) for venue in venues):
        return []
    first = max(series[venue][0][0] for venue in venues)
    last = min(series[venue][-1][0] for venue in venues)
    times = {venue: [row[0] for row in series[venue]] for venue in venues}
    grid = []
    for t in range((first // 1_000_000_000 + 1) * 1_000_000_000,
                   last + 1, 1_000_000_000):
        mids = {}
        for venue in venues:
            index = bisect.bisect_right(times[venue], t) - 1
            if index < 0 or t - times[venue][index] > max_age_ns:
                break
            mids[venue] = series[venue][index][1]
        if len(mids) == len(venues):
            grid.append((t, mids))
    return grid


def analyze(path: Path, max_age_ms: int) -> dict:
    series = load(path)
    grid = snapshots(series, max_age_ms * 1_000_000)
    by_second = {t // 1_000_000_000: mids for t, mids in grid}
    seconds = sorted(by_second)
    results = {}
    for venue in ("binance_usdm", "hyperliquid"):
        observations = []
        for sec in seconds:
            if sec - seconds[0] < 60 or (sec - seconds[0]) % 5 != 0:
                continue
            now = by_second.get(sec)
            prev = by_second.get(sec - 1)
            future = by_second.get(sec + 5)
            if not now or not prev or not future:
                continue
            basis_history = []
            for prior_sec in range(sec - 60, sec):
                old = by_second.get(prior_sec)
                if old:
                    basis_history.append((old[venue] / old["arcus"] - 1) * 10_000)
            if len(basis_history) < 45:
                continue
            basis_now = (now[venue] / now["arcus"] - 1) * 10_000
            relative_move = ((now[venue] / prev[venue] - 1) -
                             (now["arcus"] / prev["arcus"] - 1)) * 10_000
            arcus_future = (future["arcus"] / now["arcus"] - 1) * 10_000
            observations.append({"basis_residual_bps": basis_now - median(basis_history),
                                 "relative_one_second_move_bps": relative_move,
                                 "future_arcus_five_second_bps": arcus_future})
        signals = {}
        for name in ("basis_residual_bps", "relative_one_second_move_bps"):
            thresholds = {}
            for threshold in (0.25, 0.5, 1.0, 2.0):
                selected = [row for row in observations if abs(row[name]) >= threshold]
                signed = [(1 if row[name] > 0 else -1) * row["future_arcus_five_second_bps"]
                          for row in selected]
                thresholds[str(threshold)] = {
                    "independent_five_second_windows": len(selected),
                    "mean_signed_arcus_move_bps": round(mean(signed), 4) if signed else None,
                    "directional_hit_rate": round(sum(value > 0 for value in signed) / len(signed), 4)
                    if signed else None,
                }
            signals[name] = thresholds
        basis_values = [(mids[venue] / mids["arcus"] - 1) * 10_000 for _, mids in grid]
        results[venue] = {"synchronized_one_second_samples": len(grid),
                          "median_external_minus_arcus_basis_bps": round(median(basis_values), 4)
                          if basis_values else None, "signals": signals}
    return {"schema": "arcus-hype-crossvenue-causal-leadlag-v1", "input": str(path),
            "max_last_known_quote_age_ms": max_age_ms,
            "observed_bbo_updates": {venue: len(rows) for venue, rows in series.items()},
            "results": results,
            "interpretation": "Read-only price prediction screen. Venue source clock offsets, basis, queue position, fees and fill selection prevent this from being a trading PnL estimate."}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--max-age-ms", type=int, default=5000)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 500 <= args.max_age_ms <= 10000:
        parser.error("max age must be 500..=10000 ms")
    report = analyze(args.capture, args.max_age_ms)
    rendered = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
