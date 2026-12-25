#!/usr/bin/env python3
"""Screen passive quote distances against public trade-through and taker exits.

This is a causal, non-overlapping public-data screen. Touches are not own fills;
results are conditional exit proxies, not a strategy EV or live admission.
"""

from __future__ import annotations

import argparse
import bisect
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import mean, median


def load_audit(path: Path):
    books, trades = [], []
    seen = set()
    for line in path.open(encoding="utf-8"):
        row = json.loads(line)
        kind = row.get("kind")
        if kind == "QUOTE_DECISION":
            bid, ask = row.get("best_bid") or {}, row.get("best_ask") or {}
            if bid.get("price") and ask.get("price"):
                books.append((int(row["at_epoch_ns"]), float(bid["price"]), float(ask["price"])))
        elif kind == "PUBLIC_TRADE":
            trade_id = row.get("trade_id")
            if trade_id in seen or row.get("side") not in ("BUY", "SELL"):
                continue
            seen.add(trade_id)
            ts, source = row.get("at_epoch_ns"), row.get("source_timestamp")
            if not isinstance(ts, int) or not isinstance(source, int) or not 0 <= (ts - source * 1000) / 1e6 <= 1000:
                continue
            trades.append((ts, row["side"], float(row["price"]), str(row.get("taker_order_id") or trade_id)))
    return books, trades


def load_capture(normalized: Path, raw: Path):
    sides = {}
    for line in raw.open(encoding="utf-8"):
        row = json.loads(line)
        message = row.get("raw") or {}
        if message.get("channel") != "trades":
            continue
        for trade in message.get("contents") or []:
            if trade.get("tradeId") and trade.get("side") in ("BUY", "SELL"):
                sides[str(trade["tradeId"])] = trade["side"]
    books, trades, seen = [], [], set()
    for line in normalized.open(encoding="utf-8"):
        row = json.loads(line)
        kind = row.get("kind")
        if kind in ("SNAPSHOT", "DELTA") and row.get("best_bid") and row.get("best_ask"):
            books.append((int(row["received_at_epoch_ns"]), float(row["best_bid"][0]), float(row["best_ask"][0])))
        elif kind == "PUBLIC_TRADE":
            trade_id = str(row.get("trade_id"))
            if trade_id in seen or trade_id not in sides:
                continue
            seen.add(trade_id)
            ts, source = row.get("received_at_epoch_ns"), row.get("source_timestamp_micros")
            # The receiving machine's wall clock can differ from Arcus UTC.
            # Replay causally by receive time; do not mistake clock skew for a
            # missing public trade. Source time is retained for diagnostics.
            if not isinstance(ts, int) or not isinstance(source, int) or ts <= 0 or source <= 0:
                continue
            trades.append((ts, sides[trade_id], float(row["price"]), str(row.get("taker_order_id") or trade_id)))
    return books, trades


def valid_tick_price(price, is_buy, tick_size):
    if tick_size <= 0:
        return price
    units = round(price / tick_size, 9)
    return (math.floor(units) if is_buy else math.ceil(units)) * tick_size


def screen(books, trades, hold_seconds=20, fee_bps=2.25, slippage_bps=1.0,
           tick_size=0.0):
    books.sort()
    trades.sort()
    if not books or not trades:
        raise ValueError("book observations and public trades are both required")
    times = [row[0] for row in books]
    trade_times = [row[0] for row in trades]
    spacing_ns = hold_seconds * 1_000_000_000
    start_ns = books[0][0]
    stop_ns = books[-1][0] - (hold_seconds + 30) * 1_000_000_000
    samples = defaultdict(lambda: {"windows": 0, "touch": 0, "through": 0, "exit5": [], "exit30": []})
    spreads = []
    for start in range(start_ns, stop_ns, spacing_ns):
        bi = bisect.bisect_left(times, start)
        if bi >= len(books) or times[bi] - start > 1_000_000_000:
            continue
        _, bid, ask = books[bi]
        if bid <= 0 or ask <= bid:
            continue
        mid = (bid + ask) / 2
        spreads.append((ask - bid) / mid * 10_000)
        left = bisect.bisect_left(trade_times, start + 250_000_000)
        right = bisect.bisect_left(trade_times, start + spacing_ns)
        window_trades = trades[left:right]
        for side in ("BUY", "SELL"):
            for distance_bps in (0, 1, 2, 3, 4, 5, 6, 8, 10):
                raw_price = bid * (1 - distance_bps / 10_000) if side == "BUY" else ask * (1 + distance_bps / 10_000)
                price = valid_tick_price(raw_price, side == "BUY", tick_size)
                group = samples[(side, distance_bps)]
                group["windows"] += 1
                hit = None
                for trade in window_trades:
                    ts, taker_side, trade_price, _sweep = trade
                    if taker_side == side:
                        continue
                    touched = trade_price <= price if side == "BUY" else trade_price >= price
                    if touched:
                        hit = (ts, trade_price)
                        break
                if hit is None:
                    continue
                group["touch"] += 1
                if (hit[1] < price if side == "BUY" else hit[1] > price):
                    group["through"] += 1
                for horizon in (5, 30):
                    target = hit[0] + horizon * 1_000_000_000
                    xi = bisect.bisect_left(times, target)
                    if xi >= len(books) or times[xi] - target > 2_000_000_000:
                        continue
                    _, exit_bid, exit_ask = books[xi]
                    exit_price = exit_bid if side == "BUY" else exit_ask
                    gross = (exit_price - price) / price * 10_000 * (1 if side == "BUY" else -1)
                    group[f"exit{horizon}"].append(gross - fee_bps - slippage_bps)
    output = {}
    for (side, distance), group in sorted(samples.items()):
        output[f"{side}_{distance}bps"] = {
            "independent_20s_windows": group["windows"],
            "first_touch_windows": group["touch"],
            "strict_through_windows": group["through"],
            "taker_exit_net_bps_conditional_on_touch": {
                str(h): {"n": len(group[f"exit{h}"]), "mean": round(mean(group[f"exit{h}"]), 3) if group[f"exit{h}"] else None,
                         "median": round(median(group[f"exit{h}"]), 3) if group[f"exit{h}"] else None}
                for h in (5, 30)
            },
        }
    return {"book_observations": len(books), "unique_public_trades": len(trades),
            "span_seconds": round((books[-1][0] - books[0][0]) / 1e9, 1),
            "median_observed_spread_bps": round(median(spreads), 4) if spreads else None,
            "assumed_taker_exit_fee_bps": fee_bps, "assumed_exit_slippage_bps": slippage_bps,
            "hold_seconds": hold_seconds, "scenarios": output,
            "tick_size": tick_size,
            "interpretation": "Non-overlapping public-touch screen; no queue/fill probability, cancel/reprice or actual PnL. In-sample selection is exploratory."}


def passive_exit_upper_bound(books, trades, hold_seconds=20, timeout_seconds=300,
                             fee_bps=2.25, slippage_bps=1.0, tick_size=0.0):
    """Optimistic full-cycle proxy: each public touch fills, then a maker exit can fill on touch."""
    exit_targets = (0, 1, 2, 4, 6, "2_to_1_after_60s", "1_to_0_after_60s")
    def effective_target(target, elapsed_ns):
        if target == "2_to_1_after_60s":
            return 2 if elapsed_ns < 60_000_000_000 else 1
        if target == "1_to_0_after_60s":
            return 1 if elapsed_ns < 60_000_000_000 else 0
        return target
    books.sort()
    trades.sort()
    book_times = [row[0] for row in books]
    trade_times = [row[0] for row in trades]
    stop = books[-1][0] - (hold_seconds + timeout_seconds) * 1_000_000_000
    stats = defaultdict(lambda: {"eligible_windows": 0, "entry_touches": 0, "passive_exit_touches": 0,
                                 "forced_exits": 0, "net_bps": [], "exit_wait_seconds": []})
    for start in range(books[0][0], stop, hold_seconds * 1_000_000_000):
        bi = bisect.bisect_left(book_times, start)
        if bi >= len(books) or book_times[bi] - start > 1_000_000_000:
            continue
        _, bid, ask = books[bi]
        if not 0 < bid < ask:
            continue
        entry_trades = trades[bisect.bisect_left(trade_times, start + 250_000_000):
                              bisect.bisect_left(trade_times, start + hold_seconds * 1_000_000_000)]
        for side in ("BUY", "SELL"):
            sign = 1 if side == "BUY" else -1
            for distance_bps in (0, 2, 4, 6, 8, "inside_1tick"):
                if distance_bps == "inside_1tick":
                    if tick_size <= 0 or ask - bid <= 2 * tick_size:
                        continue
                    raw_entry = bid + tick_size if sign == 1 else ask - tick_size
                else:
                    raw_entry = bid * (1 - distance_bps / 10_000) if sign == 1 else ask * (1 + distance_bps / 10_000)
                entry = valid_tick_price(raw_entry, sign == 1, tick_size)
                for target_bps in exit_targets:
                    stats[(side, distance_bps, target_bps)]["eligible_windows"] += 1
                fill = next((t for t in entry_trades if t[1] != side and
                             (t[2] <= entry if sign == 1 else t[2] >= entry)), None)
                if fill is None:
                    continue
                for target_bps in exit_targets:
                    group = stats[(side, distance_bps, target_bps)]
                    group["entry_touches"] += 1
                    end = fill[0] + timeout_seconds * 1_000_000_000
                    exit_trades = trades[bisect.bisect_left(trade_times, fill[0] + 250_000_000):
                                         bisect.bisect_left(trade_times, end)]
                    exit_touch = None
                    for trade in exit_trades:
                        if trade[1] != side:
                            continue
                        target_now = effective_target(target_bps, trade[0] - fill[0])
                        exit_target = valid_tick_price(entry * (1 + sign * target_now / 10_000), sign == -1, tick_size)
                        if (trade[2] >= exit_target if sign == 1 else trade[2] <= exit_target):
                            exit_touch = trade
                            break
                    if exit_touch:
                        group["passive_exit_touches"] += 1
                        realized_target = effective_target(target_bps, exit_touch[0] - fill[0])
                        group["net_bps"].append(realized_target)
                        group["exit_wait_seconds"].append((exit_touch[0] - fill[0]) / 1e9)
                    else:
                        xi = bisect.bisect_left(book_times, end)
                        if xi >= len(books) or book_times[xi] - end > 2_000_000_000:
                            continue
                        _, exit_bid, exit_ask = books[xi]
                        exit_price = exit_bid if sign == 1 else exit_ask
                        group["forced_exits"] += 1
                        group["net_bps"].append(sign * (exit_price - entry) / entry * 10_000 - fee_bps - slippage_bps)
    return {f"{side}_{distance if isinstance(distance, str) else str(distance) + 'bps'}_entry_{target if isinstance(target, str) else str(target) + 'bps'}_exit": {
        "eligible_windows": group["eligible_windows"],
        "entry_touch_windows": group["entry_touches"],
        "public_touch_rate_proxy": round(group["entry_touches"] / group["eligible_windows"], 4) if group["eligible_windows"] else None,
        "optimistic_passive_exit_touch_windows": group["passive_exit_touches"],
        "timeout_taker_exit_windows": group["forced_exits"],
        "optimistic_full_cycle_net_mean_bps": round(mean(group["net_bps"]), 3) if group["net_bps"] else None,
        "optimistic_net_bps_per_eligible_window": round(sum(group["net_bps"]) / group["eligible_windows"], 3) if group["eligible_windows"] else None,
        "median_exit_wait_seconds": round(median(group["exit_wait_seconds"]), 1) if group["exit_wait_seconds"] else None,
    } for (side, distance, target), group in sorted(stats.items(), key=lambda item: (item[0][0], str(item[0][1]), str(item[0][2])))}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--audit", type=Path)
    group.add_argument("--normalized", type=Path)
    parser.add_argument("--raw", type=Path)
    parser.add_argument("--hold-seconds", type=int, default=20)
    parser.add_argument("--taker-fee-bps", type=float, default=2.25)
    parser.add_argument("--exit-slippage-bps", type=float, default=1.0)
    parser.add_argument("--tick-size", type=float, default=0.0,
                        help="Exchange price tick; quotes are rounded to valid passive prices")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.normalized and not args.raw:
        parser.error("--raw is required with --normalized")
    books, trades = load_audit(args.audit) if args.audit else load_capture(args.normalized, args.raw)
    result = screen(books, trades, args.hold_seconds, args.taker_fee_bps, args.exit_slippage_bps,
                    args.tick_size)
    result["optimistic_passive_exit_upper_bound"] = passive_exit_upper_bound(
        books, trades, args.hold_seconds, 300, args.taker_fee_bps, args.exit_slippage_bps,
        args.tick_size)
    rendered = json.dumps(result, indent=2)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    main()
