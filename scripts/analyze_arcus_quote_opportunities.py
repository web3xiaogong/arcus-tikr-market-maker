#!/usr/bin/env python3
"""Compare observed Arcus trade-through opportunities with live and at-best quotes.

Touches are public-trade proxies, never assumed fills or calibrated fill odds.
The exit calculation assumes an immediate taker exit at a later observed BBO.
"""

from __future__ import annotations

import argparse
import bisect
import json
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path
from statistics import median


HORIZONS_SECONDS = (5, 30)
MAX_BOOK_AGE_MS = 1_000
MAX_TRADE_SOURCE_AGE_MS = 1_000
MAX_EXIT_OBSERVATION_DELAY_NS = 2_000_000_000


def decimal(value: object) -> Decimal | None:
    try:
        return Decimal(str(value))
    except (InvalidOperation, TypeError, ValueError):
        return None


def median_or_none(values: list[float]) -> float | None:
    return round(median(values), 4) if values else None


def analyze(path: Path, maker_fee_bps: Decimal | None, taker_fee_bps: Decimal | None,
            exit_slippage_bps: Decimal) -> dict:
    rows = [json.loads(line) for line in path.open(encoding="utf-8") if line.strip()]
    starts = [row for row in rows if row.get("kind") == "START"]
    start = starts[0] if starts else {}
    fee_source = "CALLER_OVERRIDE" if maker_fee_bps is not None or taker_fee_bps is not None else start.get("fee_budget_provenance", "UNKNOWN")
    maker_fee_bps = maker_fee_bps if maker_fee_bps is not None else decimal(start.get("maker_fee_bps"))
    taker_fee_bps = taker_fee_bps if taker_fee_bps is not None else decimal(start.get("taker_fee_bps"))
    if maker_fee_bps is None or taker_fee_bps is None:
        raise ValueError("maker and taker fees must come from the run START record or CLI arguments")
    decisions = [row for row in rows if row.get("kind") == "QUOTE_DECISION"]
    observation_times = [int(row["at_epoch_ns"]) for row in decisions]
    quote_distance = defaultdict(list)
    for row in decisions:
        bid = decimal((row.get("best_bid") or {}).get("price"))
        ask = decimal((row.get("best_ask") or {}).get("price"))
        if bid is None or ask is None or bid <= 0 or ask <= bid:
            continue
        mid = (bid + ask) / 2
        for side, best in (("BUY", bid), ("SELL", ask)):
            target = decimal((row.get("bid" if side == "BUY" else "ask") or {}).get("price"))
            if target is not None:
                distance = best - target if side == "BUY" else target - best
                quote_distance[side].append(float(distance / mid * 10_000))

    # One taker sweep may contain many trade prints. Count it once per quote
    # scenario so a large sweep does not masquerade as many independent events.
    eligible = defaultdict(set)
    touches: dict[tuple, dict] = {}
    through = set()
    trade_ids = set()
    trade_count = 0
    invalid_trades = 0
    source_age_ms = []
    active_prices: dict[str, tuple[Decimal, int]] = {}
    submitted_at: dict[str, int] = {}
    cancel_request_lifetimes = []
    for row in rows:
        kind = row.get("kind")
        if kind == "ALO_SUBMITTED":
            client = row.get("client_id")
            price = decimal(row.get("price"))
            ts = row.get("at_epoch_ns")
            if client and price is not None and isinstance(ts, int):
                active_prices[str(client)] = (price, ts)
                submitted_at[str(client)] = ts
            continue
        if kind == "ALO_MODIFY_SUBMITTED":
            client = str(row.get("client_id") or "")
            price = decimal(row.get("new_price"))
            ts = row.get("at_epoch_ns")
            if client in active_prices and price is not None and isinstance(ts, int):
                active_prices[client] = (price, ts)
            continue
        if kind in ("STALE_QUOTE_CANCEL_DURING_RECONCILE", "ALO_CANCEL_SUBMITTED"):
            client = str(row.get("client_id") or "")
            ts = row.get("at_epoch_ns")
            if client in submitted_at and isinstance(ts, int):
                cancel_request_lifetimes.append((ts - submitted_at.pop(client)) / 1_000_000_000)
            active_prices.pop(client, None)
            continue
        if kind != "PUBLIC_TRADE":
            continue
        trade_id = row.get("trade_id")
        if trade_id is not None and str(trade_id) in trade_ids:
            continue
        if trade_id is not None:
            trade_ids.add(str(trade_id))
        trade_count += 1
        side = row.get("side")
        price = decimal(row.get("price"))
        ts = row.get("at_epoch_ns")
        book_age = row.get("book_age_ms")
        source_ts = row.get("source_timestamp")
        age_ms = ((ts - source_ts * 1_000) / 1_000_000
                  if isinstance(ts, int) and isinstance(source_ts, int) else None)
        if age_ms is not None:
            source_age_ms.append(age_ms)
        if (side not in ("BUY", "SELL") or price is None or price <= 0
                or not isinstance(ts, int) or not isinstance(book_age, int)
                or book_age > MAX_BOOK_AGE_MS or age_ms is None
                or not 0 <= age_ms <= MAX_TRADE_SOURCE_AGE_MS):
            invalid_trades += 1
            continue
        maker_side = "SELL" if side == "BUY" else "BUY"
        sweep = str(row.get("taker_order_id") or row.get("trade_id") or f"arrival-{ts}")
        candidates = [("at_best", 1, row.get("best_ask") if maker_side == "SELL" else row.get("best_bid"))]
        for quote in row.get("resting_quotes", []):
            client = str(quote.get("client_id"))
            if (quote.get("side") != maker_side or not quote.get("confirmed_open")
                    or client not in active_prices
                    or active_prices[client][0] != decimal(quote.get("price"))
                    or active_prices[client][1] > ts):
                continue
            layer = int(quote.get("layer", 0))
            candidates.append(("current_status_only", layer, quote))
            if row.get("account_fresh") and row.get("ledger_reconciled"):
                candidates.append(("current_fresh", layer, quote))
        for scenario, layer, quote in candidates:
            quote_price = decimal((quote or {}).get("price"))
            if quote_price is None or quote_price <= 0 or not 1 <= layer <= 3:
                continue
            group = (scenario, maker_side, layer)
            key = (*group, sweep)
            eligible[group].add(sweep)
            touched = price >= quote_price if maker_side == "SELL" else price <= quote_price
            if not touched:
                continue
            if key not in touches:
                touches[key] = {"ts": ts, "entry": quote_price, "side": maker_side,
                                "trade_price": price}
            strictly_through = price > quote_price if maker_side == "SELL" else price < quote_price
            if strictly_through:
                through.add(key)

    groups = {}
    all_groups = sorted(set(eligible) | {key[:3] for key in touches})
    for group in all_groups:
        hits = [(key, value) for key, value in touches.items() if key[:3] == group]
        exits = {horizon: [] for horizon in HORIZONS_SECONDS}
        for _, hit in hits:
            for horizon in HORIZONS_SECONDS:
                target = hit["ts"] + horizon * 1_000_000_000
                index = bisect.bisect_left(observation_times, target)
                if index >= len(decisions) or observation_times[index] - target > MAX_EXIT_OBSERVATION_DELAY_NS:
                    continue
                bbo_key = "best_bid" if hit["side"] == "BUY" else "best_ask"
                exit_price = decimal((decisions[index].get(bbo_key) or {}).get("price"))
                if exit_price is None or exit_price <= 0:
                    continue
                direction = Decimal(1) if hit["side"] == "BUY" else Decimal(-1)
                gross = direction * (exit_price - hit["entry"]) / hit["entry"] * 10_000
                exits[horizon].append(float(gross - maker_fee_bps - taker_fee_bps - exit_slippage_bps))
        n_eligible = len(eligible[group])
        groups[f"{group[0]}_{group[1]}_L{group[2]}"] = {
            "eligible_independent_taker_sweeps": n_eligible,
            "touch_sweeps": len(hits),
            "strict_trade_through_sweeps": sum(key in through for key, _ in hits),
            "touch_fraction_proxy": round(len(hits) / n_eligible, 6) if n_eligible else None,
            "taker_exit_net_proxy_bps": {
                str(horizon): {"samples": len(exits[horizon]),
                               "median": median_or_none(exits[horizon]),
                               "mean": round(sum(exits[horizon]) / len(exits[horizon]), 4)
                               if exits[horizon] else None}
                for horizon in HORIZONS_SECONDS
            },
        }
    return {
        "run_id": start.get("run_id") or path.parent.name,
        "market": start.get("market"),
        "public_trade_prints": trade_count,
        "unique_trade_ids": len(trade_ids),
        "excluded_invalid_or_book_or_trade_older_than_1s": invalid_trades,
        "source_to_receive_age_ms": {"median": median_or_none(source_age_ms),
                                     "max": round(max(source_age_ms), 4) if source_age_ms else None},
        "quote_decisions": len(decisions),
        "order_lifecycle": {"submitted_orders": sum(row.get("kind") == "ALO_SUBMITTED" for row in rows),
                            "cancel_requested_orders": len(cancel_request_lifetimes),
                            "median_seconds_submit_to_cancel_request": median_or_none(cancel_request_lifetimes),
                            "remaining_without_cancel_request": len(submitted_at)},
        "target_distance_from_best_bps_median": {side: median_or_none(values)
                                                  for side, values in quote_distance.items()},
        "assumed_costs_bps": {"maker_entry": str(maker_fee_bps),
                              "taker_exit": str(taker_fee_bps),
                              "exit_slippage": str(exit_slippage_bps),
                              "fee_provenance": fee_source},
        "scenarios": groups,
        "interpretation": "Public touch/through and taker-exit markout proxies only; current_fresh requires a fresh reconciled account, while current_status_only relies on locally observed Open status. No fill or queue probability is inferred.",
        "limitations": ["at_best is hypothetical and excludes queue ahead, order placement latency and market impact",
                        "receive-time order/book alignment does not prove exchange event ordering",
                        "costs are caller assumptions; actual account PnL requires account reconciliation"],
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path, help="controlled_events.jsonl from one bounded live run")
    parser.add_argument("--maker-fee-bps", type=Decimal)
    parser.add_argument("--taker-fee-bps", type=Decimal)
    parser.add_argument("--exit-slippage-bps", type=Decimal, default=Decimal("1"))
    args = parser.parse_args()
    print(json.dumps(analyze(args.audit, args.maker_fee_bps, args.taker_fee_bps,
                             args.exit_slippage_bps), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
