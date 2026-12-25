#!/usr/bin/env python3
"""Public-data counterfactual for a small quote one tick inside Arcus BBO.

The quote is held for 20 seconds. Its hypothetical maker fill requires a
subsequent taker print large enough for $25 while the quote is still at the
best price. An exit targets five bps passively for 300 seconds, then crosses.
This cannot establish own queue priority, market impact, or live profitability.
"""

import argparse
import bisect
import json
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path

from fit_arcus_public_arrival_intensity import load_rows

WINDOW_NS = 20_000_000_000
HORIZON_NS = 300_000_000_000


def study(path: Path) -> dict:
    rows, _, tick_text = load_rows(path)
    if any(row.get("kind") in ("ALO_SUBMITTED", "ALO_MODIFY_SUBMITTED") for row in rows):
        raise ValueError("inside-spread replay requires public collection without own orders")
    tick = Decimal(tick_text)
    books = sorted((row for row in rows if row["kind"] == "QUOTE_DECISION"), key=lambda row: row["at_epoch_ns"])
    book_times = [row["at_epoch_ns"] for row in books]
    trades = []
    for row in rows:
        if row.get("kind") != "PUBLIC_TRADE" or not isinstance(row.get("sequence_number"), int):
            continue
        received = row["at_epoch_ns"]
        if row.get("source_age_ms") is not None and not -250 <= row["source_age_ms"] <= 1000:
            continue
        index = bisect.bisect_right(book_times, received) - 1
        while index >= 0 and (not isinstance(books[index].get("global_sequence_id"), int)
                              or books[index]["global_sequence_id"] >= row["sequence_number"]):
            index -= 1
        if index < 0 or received - book_times[index] > 1_000_000_000:
            continue
        row["prior_book"] = books[index]
        trades.append(row)
    trades.sort(key=lambda row: row["at_epoch_ns"])
    trade_times = [row["at_epoch_ns"] for row in trades]
    phases = {}
    for phase_seconds in (0, 5, 10, 15):
        phase = phase_seconds * 1_000_000_000
        first = (book_times[0] // WINDOW_NS) * WINDOW_NS + phase
        if first < book_times[0]:
            first += WINDOW_NS
        sides = {"BUY": {"eligible_windows": 0, "entry_opportunities": 0, "complete_cycles": []},
                 "SELL": {"eligible_windows": 0, "entry_opportunities": 0, "complete_cycles": []}}
        for start in range(first, book_times[-1] - WINDOW_NS + 1, WINDOW_NS):
            index = bisect.bisect_right(book_times, start) - 1
            if index < 0 or start - book_times[index] > 1_000_000_000:
                continue
            book = books[index]
            bid = Decimal(book["best_bid"]["price"])
            ask = Decimal(book["best_ask"]["price"])
            if ask - bid < tick * 2:
                continue
            for side in ("BUY", "SELL"):
                slot = sides[side]
                slot["eligible_windows"] += 1
                quote = bid + tick if side == "BUY" else ask - tick
                filled = None
                for trade in trades[bisect.bisect_left(trade_times, start):bisect.bisect_right(trade_times, start + WINDOW_NS)]:
                    if trade["side"] != ("SELL" if side == "BUY" else "BUY"):
                        continue
                    prior = trade["prior_book"]
                    prior_bid = Decimal(prior["best_bid"]["price"])
                    prior_ask = Decimal(prior["best_ask"]["price"])
                    still_best = prior_bid <= quote < prior_ask if side == "BUY" else prior_bid < quote <= prior_ask
                    crosses = Decimal(trade["price"]) <= quote if side == "BUY" else Decimal(trade["price"]) >= quote
                    if still_best and crosses and Decimal(trade["quantity"]) * quote >= 25:
                        filled = trade["at_epoch_ns"]
                        break
                if filled is None:
                    continue
                slot["entry_opportunities"] += 1
                if filled + HORIZON_NS > book_times[-1]:
                    continue
                exit_index = bisect.bisect_left(book_times, filled + HORIZON_NS)
                if exit_index >= len(books) or book_times[exit_index] - filled - HORIZON_NS > 2_000_000_000:
                    continue
                exit_book = books[exit_index]
                ioc = Decimal(exit_book["best_bid" if side == "BUY" else "best_ask"]["price"])
                forced = ((ioc - quote) if side == "BUY" else (quote - ioc)) * 10000 / quote - Decimal("3.25")
                raw_target = quote * (Decimal(1) + (Decimal(1) if side == "BUY" else Decimal(-1)) * Decimal(5) / 10000)
                target = (raw_target / tick).to_integral_value(rounding=ROUND_CEILING if side == "BUY" else ROUND_FLOOR) * tick
                gain = ((target - quote) if side == "BUY" else (quote - target)) * 10000 / quote
                opposite = "BUY" if side == "BUY" else "SELL"
                future = trades[bisect.bisect_right(trade_times, filled):bisect.bisect_right(trade_times, filled + HORIZON_NS)]
                touch = any(row["side"] == opposite and (Decimal(row["price"]) >= target if side == "BUY" else Decimal(row["price"]) <= target) for row in future)
                strict = any(row["side"] == opposite and (Decimal(row["price"]) > target if side == "BUY" else Decimal(row["price"]) < target) for row in future)
                slot["complete_cycles"].append({"filled_at_ns": filled, "entry": str(quote), "target": str(target),
                                                 "touch_exit": touch, "strict_exit": strict,
                                                 "optimistic_touch_net_bps": round(float(gain if touch else forced), 4),
                                                 "strict_trade_through_net_bps": round(float(gain if strict else forced), 4)})
        phases[str(phase_seconds)] = sides
    return {"market": next(row.get("market") for row in rows if row.get("kind") == "START"),
            "file": str(path), "method": "20s causal one-tick-inside quote; 25 USD public print; 300s passive 5bps exit or IOC",
            "phases": phases, "limitations": "Counterfactual assumes the improved quote gets first price priority and does not change future trades. Public trade-through is stronger than touch but neither proves own fills or live PnL. Phase scenarios overlap and are not independent."}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("capture", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = study(args.capture)
    payload = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload, encoding="utf-8")
    else:
        print(payload)
