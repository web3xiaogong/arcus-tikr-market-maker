#!/usr/bin/env python3
"""Estimate public sweep arrival intensity by quote distance from Arcus live audits.

This is a causal public-flow proxy for GLFT calibration, not our queue-fill rate.
"""

import argparse
import bisect
import json
import math
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from statistics import median, pstdev

DISTANCES_BPS = (0, 0.25, 0.5, 1, 2, 3, 4, 5, 8)
PASSIVE_TARGETS_BPS = (0.5, 1, 2, 5, 10)
MAX_DECISION_AGE_NS = 1_000_000_000
REFERENCE_QUOTE_USD = 25.0


def load_rows(path: Path) -> tuple[list[dict], bool, str | None]:
    rows = [json.loads(line) for line in path.open(encoding="utf-8") if line.strip()]
    if path.name != "market_events.jsonl":
        return rows, True, None
    raw_path = path.parents[3] / "bronze" / "arcus_mm" / path.parent.name / "arcus_public_ws.jsonl"
    market_meta = json.loads((raw_path.parent / "market_identity.json").read_text(encoding="utf-8"))
    sides = {}
    book_global_sequences = {}
    for line in raw_path.open(encoding="utf-8"):
        envelope = json.loads(line)
        event = envelope.get("raw", {})
        if event.get("channel") == "l2OrderbookUpdates" and isinstance(event.get("contents"), dict):
            book_global_sequences[envelope.get("received_at_epoch_ns")] = event["contents"].get("globalSequenceId")
        if event.get("channel") == "trades" and isinstance(event.get("contents"), list):
            for trade in event["contents"]:
                sides[str(trade.get("tradeId"))] = trade.get("side")
    converted = [{"kind": "START", "market": next((row.get("market") for row in rows if row.get("market")), None)}]
    for row in rows:
        kind = row.get("kind")
        if kind in ("SNAPSHOT", "DELTA") and row.get("best_bid") and row.get("best_ask"):
            converted.append({"kind": "QUOTE_DECISION", "at_epoch_ns": row["received_at_epoch_ns"],
                              "global_sequence_id": row.get("global_sequence_id") or book_global_sequences.get(row["received_at_epoch_ns"]),
                              "best_bid": {"price": row["best_bid"][0], "quantity": row["best_bid"][1]},
                              "best_ask": {"price": row["best_ask"][0], "quantity": row["best_ask"][1]}})
        elif kind == "PUBLIC_TRADE":
            converted.append({"kind": "PUBLIC_TRADE", "at_epoch_ns": row["received_at_epoch_ns"],
                              "source_timestamp": row.get("source_timestamp_micros"),
                              "source_age_ms": row.get("source_age_ms"),
                              "sequence_number": row.get("sequence_number"),
                              "trade_id": row.get("trade_id"), "taker_order_id": row.get("taker_order_id"),
                              "side": row.get("side") or sides.get(str(row.get("trade_id"))),
                              "price": row.get("price"), "quantity": row.get("size")})
    return converted, False, market_meta.get("tickSize")


def fit(path: Path) -> dict:
    rows, enforce_source_clock, tick_size = load_rows(path)
    own_quotes_present = any(row.get("kind") in ("ALO_SUBMITTED", "ALO_MODIFY_SUBMITTED") for row in rows)
    corrected_source_age = not enforce_source_clock and any(row.get("kind") == "PUBLIC_TRADE" and row.get("source_age_ms") is not None for row in rows)
    global_sequence_pairing = not enforce_source_clock and any(row.get("kind") == "QUOTE_DECISION" and isinstance(row.get("global_sequence_id"), int) for row in rows)
    decisions = [row for row in rows if row.get("kind") == "QUOTE_DECISION"]
    decisions.sort(key=lambda row: row["at_epoch_ns"])
    times = [row["at_epoch_ns"] for row in decisions]
    duration = (times[-1] - times[0]) / 1e9 if len(times) > 1 else 0
    second_mids = {}
    for row in decisions:
        try:
            second_mids[row["at_epoch_ns"] // 1_000_000_000] = (float(row["best_bid"]["price"]) + float(row["best_ask"]["price"])) / 2
        except (KeyError, TypeError, ValueError):
            pass
    mid_grid = []
    if second_mids:
        for second in range(min(second_mids), max(second_mids) + 1):
            if second in second_mids:
                last_mid = second_mids[second]
            mid_grid.append(last_mid)
    returns = [math.log(mid_grid[i] / mid_grid[i - 1]) * 10_000 for i in range(1, len(mid_grid))
               if mid_grid[i] > 0 and mid_grid[i - 1] > 0]
    sigma_1s = pstdev(returns) if len(returns) >= 2 else None
    sweeps = {}
    queue_clear_sweeps = {"BUY": set(), "SELL": set()}
    reference_queue_clear_sweeps = {"BUY": set(), "SELL": set()}
    complete_reference_queue_clear_sweeps = {"BUY": set(), "SELL": set()}
    valid_trades = []
    rejected = 0
    for row in rows:
        if row.get("kind") != "PUBLIC_TRADE":
            continue
        ts, source_us = row.get("at_epoch_ns"), row.get("source_timestamp")
        if (not isinstance(ts, int) or not isinstance(source_us, int)
                or (enforce_source_clock and not 0 <= ts - source_us * 1000 <= MAX_DECISION_AGE_NS)
                or (corrected_source_age and not isinstance(row.get("source_age_ms"), (int, float)))
                or (corrected_source_age and not -250 <= row["source_age_ms"] <= 1000)):
            rejected += 1
            continue
        index = bisect.bisect_right(times, ts) - 1
        if global_sequence_pairing:
            trade_sequence = row.get("sequence_number")
            if not isinstance(trade_sequence, int):
                rejected += 1
                continue
            # Book updates for the same matching event may arrive before its
            # trade message. Pair only with a causally received earlier event.
            while index >= 0 and (not isinstance(decisions[index].get("global_sequence_id"), int)
                                  or decisions[index]["global_sequence_id"] >= trade_sequence):
                index -= 1
        if index < 0 or ts - times[index] > MAX_DECISION_AGE_NS:
            rejected += 1
            continue
        decision = decisions[index]
        try:
            bid = float(decision["best_bid"]["price"])
            ask = float(decision["best_ask"]["price"])
            price = float(row["price"])
            side = row["side"]
        except (KeyError, TypeError, ValueError):
            rejected += 1
            continue
        if bid <= 0 or ask <= bid or price <= 0 or side not in ("BUY", "SELL"):
            rejected += 1
            continue
        mid = (bid + ask) / 2
        # A BUY aggressor reaches a passive ASK above the observed best ask.
        # A SELL aggressor reaches a passive BID below the observed best bid.
        depth = ((price - ask) if side == "BUY" else (bid - price)) * 10_000 / mid
        key = (side, str(row.get("taker_order_id") or row.get("trade_id") or ts))
        sweeps[key] = max(depth, sweeps.get(key, -math.inf))
        try:
            queue = float(decision["best_ask" if side == "BUY" else "best_bid"]["quantity"])
            quantity = float(row["quantity"])
            if depth >= 0 and queue > 0 and quantity > queue:
                queue_clear_sweeps[side].add(key)
            # A hypothetical new $25 order joins behind the last visible best
            # queue. A single print must consume both that queue and our size.
            # This remains a public-data proxy, not a guaranteed own fill.
            if not own_quotes_present and depth >= 0 and price == (ask if side == "BUY" else bid) and queue > 0 and quantity >= queue + REFERENCE_QUOTE_USD / price:
                reference_queue_clear_sweeps[side].add(key)
                if ts + 300_000_000_000 <= times[-1]:
                    complete_reference_queue_clear_sweeps[side].add(key)
        except (KeyError, TypeError, ValueError):
            pass
        valid_trades.append((ts, side, key, depth, bid, ask, price))
    counts = {side: {str(distance): sum(depth >= distance for (s, _), depth in sweeps.items() if s == side)
                     for distance in DISTANCES_BPS} for side in ("BUY", "SELL")}
    fits = {}
    for side in ("BUY", "SELL"):
        points = [(distance, math.log(counts[side][str(distance)] / duration))
                  for distance in DISTANCES_BPS if duration > 0 and counts[side][str(distance)] >= 3]
        if len(points) < 3:
            fits[side] = None
            continue
        xbar = sum(x for x, _ in points) / len(points)
        ybar = sum(y for _, y in points) / len(points)
        slope = sum((x - xbar) * (y - ybar) for x, y in points) / sum((x - xbar) ** 2 for x, _ in points)
        fits[side] = {"A_per_second": round(math.exp(ybar - slope * xbar), 6),
                      "k_per_bps": round(-slope, 6), "fitted_distances_bps": [x for x, _ in points]}
    # For each independent sweep, price a hypothetical maker fill at the
    # selected distance, then cross the observed book 30 seconds later.
    # This excludes queue priority and remains a public-flow counterfactual.
    exit_proxies = {}
    passive_cycles = {}
    queue_qualified_cycles = {}
    for side in ("BUY", "SELL"):
        exit_proxies[side] = {}
        passive_cycles[side] = {}
        queue_qualified_cycles[side] = {}
        for distance in DISTANCES_BPS:
            seen, outcomes = set(), []
            cycles = {f"{target}bp_{timeout}s": [] for target in PASSIVE_TARGETS_BPS for timeout in (300, 600)}
            qualified_cycles = {name: [] for name in cycles} if distance == 0 else None
            for ts, taker_side, key, depth, bid, ask, _ in sorted(valid_trades):
                if taker_side != side or depth < distance or key in seen:
                    continue
                seen.add(key)
                target_time = ts + 30_000_000_000
                index = bisect.bisect_left(times, target_time)
                if index >= len(times) or times[index] - target_time > 2_000_000_000:
                    continue
                future = decisions[index]
                try:
                    entry = ask * (1 + distance / 10_000) if side == "BUY" else bid * (1 - distance / 10_000)
                    exit_price = float(future["best_ask" if side == "BUY" else "best_bid"]["price"])
                    gross = (entry - exit_price) * 10_000 / entry if side == "BUY" else (exit_price - entry) * 10_000 / entry
                except (KeyError, TypeError, ValueError):
                    continue
                outcomes.append(gross - 2.25 - 1.0)
                for timeout in (300, 600):
                    timeout_ns = timeout * 1_000_000_000
                    if ts + timeout_ns > times[-1]:
                        continue
                    timeout_index = bisect.bisect_left(times, ts + timeout_ns)
                    if timeout_index >= len(times) or times[timeout_index] - ts - timeout_ns > 2_000_000_000:
                        continue
                    future_timeout = decisions[timeout_index]
                    try:
                        timeout_exit = float(future_timeout["best_ask" if side == "BUY" else "best_bid"]["price"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    forced_gross = (entry - timeout_exit) * 10_000 / entry if side == "BUY" else (timeout_exit - entry) * 10_000 / entry
                    for target in PASSIVE_TARGETS_BPS:
                        passive_target = entry * (1 - target / 10_000) if side == "BUY" else entry * (1 + target / 10_000)
                        if tick_size:
                            tick = Decimal(tick_size)
                            raw_target = Decimal(str(entry)) * (Decimal(1) + (Decimal(-1) if side == "BUY" else Decimal(1)) * Decimal(str(target)) / Decimal(10_000))
                            passive_target = float((raw_target / tick).to_integral_value(rounding=ROUND_FLOOR if side == "BUY" else ROUND_CEILING) * tick)
                        captured = (entry - passive_target) * 10_000 / entry if side == "BUY" else (passive_target - entry) * 10_000 / entry
                        touched = any(ts < other_ts <= ts + timeout_ns and other_side != side and
                                      (other_price <= passive_target if side == "BUY" else other_price >= passive_target)
                                      for other_ts, other_side, _, _, _, _, other_price in valid_trades)
                        outcome = (touched, captured if touched else forced_gross - 2.25 - 1.0)
                        name = f"{target}bp_{timeout}s"
                        cycles[name].append(outcome)
                        if qualified_cycles is not None and key in reference_queue_clear_sweeps[side]:
                            qualified_cycles[name].append(outcome)
            exit_proxies[side][str(distance)] = {"samples": len(outcomes),
                                                 "mean_net_bps": round(sum(outcomes) / len(outcomes), 4) if outcomes else None,
                                                 "median_net_bps": round(median(outcomes), 4) if outcomes else None}
            passive_cycles[side][str(distance)] = {name: {"complete_windows": len(values),
                                                              "passive_touch_assumed_fills": sum(hit for hit, _ in values),
                                                              "optimistic_mean_net_bps": round(sum(net for _, net in values) / len(values), 4) if values else None}
                                                   for name, values in cycles.items()}
            if qualified_cycles is not None:
                queue_qualified_cycles[side] = {name: {"complete_windows": len(values),
                                                        "passive_touch_assumed_fills": sum(hit for hit, _ in values),
                                                        "optimistic_mean_net_bps": round(sum(net for _, net in values) / len(values), 4) if values else None}
                                                for name, values in qualified_cycles.items()}
    volatility = [float(row["volatility_1s_bps"]) for row in rows
                  if row.get("kind") == "ENTRY_FLOW_EVIDENCE" and row.get("volatility_1s_bps") is not None]
    return {"file": path.name, "market": next((row.get("market") for row in rows if row.get("kind") == "START"), None),
            "tick_size_for_passive_exit": tick_size,
            "source_clock_filter": "receive-minus-source within 1s" if enforce_source_clock else "clock-corrected source age -250..1000ms" if corrected_source_age else "not applied; local clock offset uncorrected; receive-order book age within 1s",
            "book_trade_pairing": "last received book with global sequence strictly before trade" if global_sequence_pairing else "last received book; cross-channel global sequence unavailable",
            "duration_seconds": round(duration, 1), "independent_sweeps": len(sweeps), "rejected_prints": rejected,
            "single_print_exceeds_visible_best_queue": {side: len(keys) for side, keys in queue_clear_sweeps.items()},
            "hypothetical_25usd_order_queue_proxy_status": "NOT_APPLICABLE_OWN_QUOTES_IN_BOOK" if own_quotes_present else "HYPOTHETICAL_NEW_ORDER_BEHIND_VISIBLE_QUEUE",
            "hypothetical_25usd_order_single_print_queue_clear": None if own_quotes_present else {side: len(keys) for side, keys in reference_queue_clear_sweeps.items()},
            "hypothetical_25usd_order_queue_clear_with_300s_observation": None if own_quotes_present else {side: len(keys) for side, keys in complete_reference_queue_clear_sweeps.items()},
            "observed_1s_volatility_bps": round(sigma_1s, 4) if sigma_1s is not None else None,
            "five_minute_diffusive_scale_bps": round(sigma_1s * math.sqrt(300), 4) if sigma_1s is not None else None,
            "median_volatility_bps_per_sqrt_second": round(median(volatility), 4) if volatility else None,
            "sweep_counts_by_distance_bps": counts, "exponential_fit": fits,
            "hypothetical_taker_exit_after_30s": exit_proxies,
            "optimistic_passive_exit_or_timeout_ioc": passive_cycles,
            "optimistic_at_best_cycle_after_25usd_single_print_queue_clear": None if own_quotes_present else queue_qualified_cycles}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audits", nargs="+", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = {"status": "PUBLIC_ARRIVAL_PROXY_ONLY", "distance_reference": "bps outward from the preceding best quote, not from mid-price",
                      "volatility_definition": "standard deviation of one-second log-mid returns with last observed mid carried forward; five-minute scale multiplies by sqrt(300), not a forecast",
                      "side_definition": "BUY means an aggressive buy reaching a passive ask; SELL means an aggressive sell reaching a passive bid",
                      "runs": [fit(path) for path in args.audits],
                      "limitation": "Receive-order book snapshots do not prove venue event order, own queue position, or own fill intensity. The $25 single-print queue-clear proxy applies only to public collection without our own resting quotes; it assumes a new order joins behind the last visible best queue and ignores intervening cancellations. Existing own orders require linked order lifecycle analysis. Cycles assume every entry touch and subsequent passive exit touch fills us with no queue delay; collector passive exits are tick-rounded but hypothetical entry distances above zero are not. Forced IOC subtracts 2.25 bps fee and 1 bps assumed slippage. These overlapping counterfactuals are not actual account PnL."}
    payload = json.dumps(report, indent=2) + "\n"
    if args.output:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text(payload, encoding="utf-8")
        print(args.output)
    else:
        print(payload, end="")
