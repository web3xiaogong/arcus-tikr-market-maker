#!/usr/bin/env python3
"""Check whether causal L2 imbalance separates public taker-fill markouts.

Public trade prices approximate a hypothetical maker fill; this does not infer
own queue fills or full-cycle PnL. Keep runs separate to expose drift.
"""

from __future__ import annotations

import argparse
import bisect
import json
from pathlib import Path
from statistics import mean


def screen(path: Path):
    books, trades, seen = [], [], set()
    for line in path.open(encoding="utf-8-sig"):
        row = json.loads(line)
        if row.get("kind") == "QUOTE_DECISION":
            levels = row.get("book") or {}
            bids, asks = (levels.get("bids") or [])[:5], (levels.get("asks") or [])[:5]
            if not bids or not asks:
                continue
            bid, ask = float(bids[0]["price"]), float(asks[0]["price"])
            if not 0 < bid < ask:
                continue
            buy_depth = sum(float(level["quantity"]) / (i + 1) for i, level in enumerate(bids))
            sell_depth = sum(float(level["quantity"]) / (i + 1) for i, level in enumerate(asks))
            imbalance = (buy_depth - sell_depth) / (buy_depth + sell_depth) if buy_depth + sell_depth else 0
            books.append((int(row["at_epoch_ns"]), (bid + ask) / 2, imbalance))
        elif row.get("kind") == "PUBLIC_TRADE":
            order_id = str(row.get("taker_order_id") or row.get("trade_id"))
            if order_id in seen or row.get("side") not in ("BUY", "SELL"):
                continue
            seen.add(order_id)
            if row.get("at_epoch_ns") and row.get("price"):
                trades.append((int(row["at_epoch_ns"]), row["side"], float(row["price"])))
    books.sort()
    times = [row[0] for row in books]
    groups = {(side, label, horizon): [] for side in ("BUY", "SELL")
              for label in ("favorable_depth", "other_depth") for horizon in (30, 300)}
    for received, taker_side, price in trades:
        index = bisect.bisect_right(times, received) - 1
        if index < 0 or received - times[index] > 1_000_000_000:
            continue
        _, _, imbalance = books[index]
        maker_side = "SELL" if taker_side == "BUY" else "BUY"
        label = ("favorable_depth" if (imbalance <= -0.3 if maker_side == "SELL" else imbalance >= 0.3)
                 else "other_depth")
        for horizon in (30, 300):
            target = received + horizon * 1_000_000_000
            later = bisect.bisect_left(times, target)
            if later >= len(books) or times[later] - target > 2_000_000_000:
                continue
            future_mid = books[later][1]
            markout = (price - future_mid) / price * 10_000 * (1 if maker_side == "SELL" else -1)
            groups[maker_side, label, horizon].append(markout)
    return {"source": str(path), "independent_taker_orders": len(trades),
            "imbalance_rule": "weighted top-5 bid-minus-ask depth / total; SELL <= -0.3, BUY >= 0.3",
            "public_trade_markout_bps": {
                f"{side}_{label}_{horizon}s": {"n": len(values), "mean": round(mean(values), 3) if values else None}
                for (side, label, horizon), values in groups.items()},
            "interpretation": "Public taker trade to future mid only; no own queue fill, exit spread, fee, or full-cycle EV."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path, nargs="+")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    result = {"runs": [screen(path) for path in args.audit]}
    rendered = json.dumps(result, indent=2)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    main()
