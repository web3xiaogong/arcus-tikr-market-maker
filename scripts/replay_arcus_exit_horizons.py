#!/usr/bin/env python3
"""Counterfactual HYPE inventory timeout replay on recorded Arcus book depth.

Uses only single-entry authoritative cycles. Existing exits before a candidate
horizon retain actual PnL; remaining inventory crosses the first recorded book
at or after that horizon. This is a BBO/depth proxy, not a fill guarantee.
"""

import argparse
import bisect
import json
from decimal import Decimal
from pathlib import Path

from analyze_arcus_fill_cycles import cycles_for

HORIZONS = (30, 60, 120, 180, 240, 300)


def depth_vwap(book, is_long, quantity):
    levels = book.get("bids" if is_long else "asks") or []
    remaining = quantity
    notional = Decimal(0)
    for row in levels:
        price = Decimal(str(row["price"]))
        available = Decimal(str(row["quantity"]))
        take = min(available, remaining)
        notional += take * price
        remaining -= take
        if remaining <= 0:
            return notional / quantity
    return None


def replay(audit_dir, acceptance_dir):
    audits = {}
    for path in audit_dir.glob("*hype*controlled_events.jsonl"):
        with path.open(encoding="utf-8") as handle:
            start = json.loads(handle.readline())
        if start.get("kind") == "START":
            audits[start["run_id"]] = (path, Decimal(str(start["taker_fee_bps"])))
    samples = []
    excluded_multiple = 0
    excluded_missing_book = 0
    for path in sorted(acceptance_dir.glob("*hype*acceptance*.json")):
        acceptance = json.loads(path.read_text(encoding="utf-8-sig"))
        if acceptance.get("status") != "COMPLETE_LIFECYCLE_FLAT":
            continue
        run = acceptance["live_report"]["run_id"]
        if run not in audits:
            continue
        audit_path, taker_fee_bps = audits[run]
        quotes = [row for row in (json.loads(line) for line in audit_path.open(encoding="utf-8"))
                  if row.get("kind") == "QUOTE_DECISION" and row.get("book")]
        times = [row["at_epoch_ns"] for row in quotes]
        fills = acceptance["preflight_after"]["recent_fills"]
        for cycle in cycles_for(acceptance):
            first = next((fill for fill in fills if fill["timestamp_micros"] == cycle["entry_timestamp_micros"]), None)
            quantity = Decimal(cycle["entry_quantity"])
            if first is None or Decimal(str(first["quantity"])) != quantity:
                excluded_multiple += 1
                continue
            started = int(cycle["entry_timestamp_micros"]) * 1000
            actual_exit = int(cycle["exit_timestamp_micros"]) * 1000
            entry_price = Decimal(cycle["entry_price"])
            entry_fee = Decimal(str(first.get("fee_paid") or 0))
            original = Decimal(cycle["net_usd"])
            scenarios = {}
            for horizon in HORIZONS:
                cutoff = started + horizon * 1_000_000_000
                if actual_exit <= cutoff:
                    scenarios[str(horizon)] = {"net_usd": str(original), "route": "actual_earlier_exit"}
                    continue
                index = bisect.bisect_left(times, cutoff)
                if index >= len(times) or times[index] - cutoff > 2_000_000_000:
                    scenarios[str(horizon)] = None
                    continue
                price = depth_vwap(quotes[index]["book"], cycle["entry_side"] == "BUY", quantity)
                if price is None:
                    scenarios[str(horizon)] = None
                    continue
                gross = (price - entry_price if cycle["entry_side"] == "BUY" else entry_price - price) * quantity
                fee = price * quantity * taker_fee_bps / Decimal(10000)
                scenarios[str(horizon)] = {"net_usd": str(gross - fee - entry_fee), "route": "counterfactual_ioc",
                                           "vwap": str(price), "taker_fee_usd": str(fee),
                                           "entry_fee_usd": str(entry_fee)}
            if any(value is None for value in scenarios.values()):
                excluded_missing_book += 1
                continue
            samples.append({"run_id": run, "entry_timestamp_micros": cycle["entry_timestamp_micros"],
                            "entry_side": cycle["entry_side"], "entry_notional_usd": cycle["entry_notional_usd"],
                            "actual_net_usd": cycle["net_usd"], "actual_exit_type": cycle["exit_type"],
                            "is_forward_window": run == "run_1791030884775081870", "scenarios": scenarios})
    summaries = []
    for scope in ("earlier_runs", "last_run", "all"):
        rows = [sample for sample in samples if scope == "all" or sample["is_forward_window"] == (scope == "last_run")]
        for horizon in HORIZONS:
            for extra_slippage_bps in (Decimal(0), Decimal(1)):
                pnl = Decimal(0)
                notional = Decimal(0)
                values = []
                cross = 0
                for sample in rows:
                    scenario = sample["scenarios"][str(horizon)]
                    dollars = Decimal(scenario["net_usd"])
                    if scenario["route"] == "counterfactual_ioc":
                        cross += 1
                        dollars -= Decimal(sample["entry_notional_usd"]) * extra_slippage_bps / Decimal(10000)
                    amount = Decimal(sample["entry_notional_usd"])
                    pnl += dollars
                    notional += amount
                    values.append(dollars / amount * Decimal(10000))
                summaries.append({"scope": scope, "horizon_seconds": horizon,
                                  "extra_slippage_bps": str(extra_slippage_bps), "cycles": len(rows),
                                  "counterfactual_ioc_cycles": cross, "net_usd": str(pnl),
                                  "net_bps": str(pnl / notional * Decimal(10000)) if notional else None,
                                  "worst_cycle_bps": str(min(values)) if values else None})
    return {"schema": "arcus-own-inventory-exit-horizon-proxy-v1", "samples": samples,
            "excluded_multiple_entry_cycles": excluded_multiple,
            "excluded_missing_book_cycles": excluded_missing_book,
            "summary": summaries,
            "limitations": "Only single-entry cycles with recorded book depth. Counterfactual IOC assumes displayed depth fills immediately at snapshot VWAP, plus 2.25bps taker fee and stated extra slippage; liquidity can vanish. Existing earlier exits retain actual PnL. The last run is a chronological check, but horizons may still reflect earlier exploratory choices. This does not prove a changed live policy or forward alpha."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit-dir", type=Path, required=True)
    parser.add_argument("--acceptance-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    rendered = json.dumps(replay(args.audit_dir, args.acceptance_dir), ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
