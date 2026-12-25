#!/usr/bin/env python3
"""Estimate GLFT public order-arrival intensity without claiming queue fills.

Each non-overlapping window gets one causal book and independent taker sweeps.
A sweep counts only if its execution price trades strictly through a candidate
passive quote. This estimates an upper bound on opportunity, not own fills.
"""

from __future__ import annotations

import argparse
import bisect
import json
import math
from pathlib import Path
from statistics import pstdev

from screen_arcus_quote_economics import load_audit, load_capture, valid_tick_price


def sampled_volatility(books):
    """100ms causal midpoint returns, expressed in bps per sqrt(second)."""
    books = sorted(books)
    if len(books) < 2:
        return {"status": "INSUFFICIENT_BOOK"}
    step = 100_000_000
    end = books[-1][0]
    start = max(books[0][0], end - 600_000_000_000)
    index = 0
    previous = None
    fresh_previous = None
    returns = []
    fresh_returns = []
    stale = 0
    for boundary in range(start + step, end + 1, step):
        while index + 1 < len(books) and books[index + 1][0] <= boundary:
            index += 1
        at, bid, ask = books[index]
        if at > boundary or not 0 < bid < ask:
            previous = None
            fresh_previous = None
            stale += 1
            continue
        mid = (bid + ask) / 2
        if previous is not None:
            returns.append((mid / previous - 1) * 10_000)
        previous = mid
        if boundary - at > 1_000_000_000:
            fresh_previous = None
            stale += 1
        else:
            if fresh_previous is not None:
                fresh_returns.append((mid / fresh_previous - 1) * 10_000)
            fresh_previous = mid
    span = (end - start) / 1e9
    if len(returns) < 5500:
        return {"status": "INSUFFICIENT_100MS_WINDOW", "samples": len(returns),
                "stale_intervals": stale, "span_seconds": round(span, 1)}
    sigma = pstdev(returns) * math.sqrt(10)
    return {"status": "OBSERVED_HOLD_LAST_VOLATILITY", "sample_interval_ms": 100,
            "target_window_seconds": 600, "span_seconds": round(span, 1),
            "hold_last_return_samples": len(returns), "fresh_return_samples": len(fresh_returns),
            "older_than_1s_intervals": stale,
            "sigma_hold_last_bps_per_sqrt_second": round(sigma, 6),
            "sigma_fresh_only_bps_per_sqrt_second": round(pstdev(fresh_returns) * math.sqrt(10), 6)
            if len(fresh_returns) >= 1000 else None,
            "one_sigma_300s_bps": round(sigma * math.sqrt(300), 3),
            "interpretation": "Receive-time 100ms hold-last midpoint volatility, as in the hftbacktest sampling convention; older-than-1s share and fresh-only estimate expose sparse-feed sensitivity. No price prediction or profit claim."}


def fit_arrivals(books, trades, tick_size: float, window_seconds: int = 20):
    if tick_size <= 0 or window_seconds <= 0:
        raise ValueError("positive tick size and window required")
    books = sorted(books)
    trades = sorted(trades)
    if not books or not trades:
        raise ValueError("book and trade observations required")
    depths = (1, 2, 3, 4, 6, 8)
    sides = ("BUY", "SELL")  # maker side; opposite taker sweeps can fill it
    counts = {(side, depth): 0 for side in sides for depth in depths}
    windows = 0
    times = [row[0] for row in books]
    trade_times = [row[0] for row in trades]
    spacing = window_seconds * 1_000_000_000
    for start in range(books[0][0], books[-1][0] - spacing, spacing):
        index = bisect.bisect_left(times, start)
        if index >= len(books) or times[index] - start > 1_000_000_000:
            continue
        _, bid, ask = books[index]
        if not 0 < bid < ask:
            continue
        mid = (bid + ask) / 2
        left = bisect.bisect_left(trade_times, start + 250_000_000)
        right = bisect.bisect_left(trade_times, start + spacing)
        # One taker order can print at several price levels. Keep its deepest
        # price, so multiple maker fills do not become independent arrivals.
        sweeps = {}
        for _, taker_side, price, order_id in trades[left:right]:
            key = (taker_side, order_id)
            if key not in sweeps:
                sweeps[key] = price
            elif taker_side == "BUY":
                sweeps[key] = max(sweeps[key], price)
            else:
                sweeps[key] = min(sweeps[key], price)
        windows += 1
        for depth in depths:
            bid_quote = valid_tick_price(mid * (1 - depth / 10_000), True, tick_size)
            ask_quote = valid_tick_price(mid * (1 + depth / 10_000), False, tick_size)
            if any(price < bid_quote for (side, _), price in sweeps.items() if side == "SELL"):
                counts["BUY", depth] += 1
            if any(price > ask_quote for (side, _), price in sweeps.items() if side == "BUY"):
                counts["SELL", depth] += 1
    if windows < 8:
        return {"status": "INSUFFICIENT_WINDOWS", "windows": windows, "window_seconds": window_seconds}
    result = {"status": "PUBLIC_ARRIVAL_SCREEN", "windows": windows,
              "window_seconds": window_seconds, "tick_size": tick_size,
              "interpretation": "Strict public trade-through; queue position and own fill probability unknown.",
              "sides": {}}
    for side in sides:
        curve = []
        fitted = []
        for depth in depths:
            count = counts[side, depth]
            probability = count / windows
            intensity = -math.log1p(-probability) / window_seconds if count < windows else None
            curve.append({"depth_bps_from_mid": depth, "through_windows": count,
                          "probability_per_window": round(probability, 6),
                          "intensity_per_second": round(intensity, 8) if intensity is not None else None})
            if count >= 2 and intensity and math.isfinite(intensity):
                fitted.append((depth, math.log(intensity)))
        fit = {"status": "UNIDENTIFIED", "reason": "fewer than three depths with at least two trade-through windows"}
        if len(fitted) >= 3:
            xs, ys = zip(*fitted)
            xbar, ybar = sum(xs) / len(xs), sum(ys) / len(ys)
            xx = sum((x - xbar) ** 2 for x in xs)
            slope = sum((x - xbar) * (y - ybar) for x, y in fitted) / xx
            total = sum((y - ybar) ** 2 for y in ys)
            residual = sum((y - (ybar + slope * (x - xbar))) ** 2 for x, y in fitted)
            r2 = 1 - residual / total if total > 0 else None
            if slope < 0 and r2 is not None and r2 >= 0.8:
                fit = {"status": "PUBLIC_INTENSITY_FIT_ONLY", "A_per_second": round(math.exp(ybar - slope * xbar), 8),
                       "k_per_bps": round(-slope, 6), "r_squared": round(r2, 4),
                       "fitted_depths": len(fitted)}
            else:
                fit = {"status": "UNIDENTIFIED", "reason": "non-decaying or poorly fitted arrival curve",
                       "slope": round(slope, 6), "r_squared": round(r2, 4) if r2 is not None else None}
        result["sides"][side] = {"curve": curve, "fit": fit}
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--audit", type=Path, nargs="+")
    group.add_argument("--normalized", type=Path)
    parser.add_argument("--raw", type=Path)
    parser.add_argument("--tick-size", type=float, required=True)
    parser.add_argument("--window-seconds", type=int, default=20)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.normalized and not args.raw:
        parser.error("--raw is required with --normalized")
    if args.audit:
        pairs = [load_audit(path) for path in args.audit]
    else:
        pairs = [load_capture(args.normalized, args.raw)]
    # Runs have disjoint time ranges. Preserve each window's own causal book.
    reports = [fit_arrivals(books, trades, args.tick_size, args.window_seconds)
               for books, trades in pairs]
    combined = fit_arrivals([book for books, _ in pairs for book in books],
                            [trade for _, trades in pairs for trade in trades],
                            args.tick_size, args.window_seconds) if len(pairs) > 1 else reports[0]
    rendered = json.dumps({"sources": [str(path) for path in (args.audit or [args.normalized])],
                           "runs": reports, "combined": combined,
                           "volatility": sampled_volatility(pairs[0][0]) if args.normalized else
                           {"status": "AUDIT_BOOK_SAMPLE_TOO_SPARSE_FOR_100MS_VOLATILITY"}}, indent=2)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    main()
