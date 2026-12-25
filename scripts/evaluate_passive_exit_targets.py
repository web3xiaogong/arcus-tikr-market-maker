#!/usr/bin/env python3
"""Screen passive exit targets after *own* Arcus entry fills.

This observes later BBO crossings only. A crossed book is not proof that our
resting order would have filled, and this screen does not assign PnL to a
counterfactual target.
"""

from __future__ import annotations

import argparse
import json
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path


def new_fills(acceptance: dict) -> list[dict]:
    before = {str(row["trade_id"]) for row in acceptance["preflight_before"]["recent_fills"]}
    fills = [row for row in acceptance["preflight_after"]["recent_fills"]
             if str(row.get("trade_id")) not in before]
    return sorted(fills, key=lambda row: int(row["timestamp_micros"]))


def completed_cycles(fills: list[dict]) -> list[dict]:
    cycles = []
    position = Decimal(0)
    entry = None
    for fill in fills:
        if position == 0:
            entry = fill
        quantity = Decimal(str(fill["quantity"]))
        position += quantity if fill["side"] == "BUY" else -quantity
        if position == 0 and entry is not None:
            cycles.append({"entry": entry, "exit": fill})
            entry = None
    return cycles


def book_path(path: Path) -> list[tuple[int, Decimal, Decimal]]:
    rows = []
    for line in path.open(encoding="utf-8-sig"):
        event = json.loads(line)
        if event.get("kind") == "QUOTE_DECISION" and event.get("best_bid") and event.get("best_ask"):
            rows.append((int(event["at_epoch_ns"]), Decimal(event["best_bid"]["price"]),
                         Decimal(event["best_ask"]["price"])))
    return rows


def screen(acceptance: dict, audit: Path, targets: list[Decimal], tick: Decimal,
           horizon_seconds: int) -> dict:
    books = book_path(audit)
    cycles = completed_cycles(new_fills(acceptance))
    results = []
    for cycle in cycles:
        entry, actual_exit = cycle["entry"], cycle["exit"]
        start = int(entry["timestamp_micros"]) * 1000
        end = start + horizon_seconds * 1_000_000_000
        observed = [(at, bid, ask) for at, bid, ask in books if start < at <= end]
        price = Decimal(entry["price"])
        target_rows = []
        for bps in targets:
            raw = price * (Decimal(1) + (bps / Decimal(10_000)) *
                           (1 if entry["side"] == "BUY" else -1))
            target = (raw / tick).to_integral_value(
                rounding=ROUND_CEILING if entry["side"] == "BUY" else ROUND_FLOOR) * tick
            crossings = [at for at, bid, ask in observed if
                         (bid >= target if entry["side"] == "BUY" else ask <= target)]
            target_rows.append({"target_bps": str(bps), "quote_price": str(target),
                                "book_cross_observed": bool(crossings),
                                "first_book_cross_seconds": round((crossings[0] - start) / 1e9, 3)
                                if crossings else None})
        results.append({"entry_side": entry["side"], "entry_price": entry["price"],
                        "entry_at_micros": entry["timestamp_micros"],
                        "actual_exit_side": actual_exit["side"],
                        "actual_exit_price": actual_exit["price"],
                        "actual_exit_type": "IOC" if str(actual_exit.get("order_ref", "")).startswith("arcus-exit-")
                        else "passive", "observed_book_points": len(observed), "targets": target_rows})
    return {"schema": "arcus-own-entry-passive-exit-target-screen-v1",
            "market": acceptance.get("market"), "horizon_seconds": horizon_seconds,
            "tick_size": str(tick), "completed_actual_cycles": len(cycles), "cycles": results,
            "interpretation": "BBO crossings are counterfactual price opportunities, not own queue fills or counterfactual PnL. Exit fill and fee must be verified in a separate mainnet run."}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("acceptance", type=Path)
    parser.add_argument("audit", type=Path)
    parser.add_argument("--targets-bps", nargs="+", type=Decimal, default=[Decimal(1), Decimal(2), Decimal(3)])
    parser.add_argument("--tick", type=Decimal, default=Decimal("0.001"))
    parser.add_argument("--horizon-seconds", type=int, default=300)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.tick <= 0 or args.horizon_seconds <= 0 or any(value <= 0 for value in args.targets_bps):
        parser.error("tick, horizon and target bps must be positive")
    report = screen(json.loads(args.acceptance.read_text(encoding="utf-8-sig")), args.audit,
                    args.targets_bps, args.tick, args.horizon_seconds)
    rendered = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
