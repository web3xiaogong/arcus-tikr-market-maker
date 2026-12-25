#!/usr/bin/env python3
"""Read-only counterfactual Arcus maker / external perp hedge book screen.

The same snapshot assumes two future Arcus maker fills that have not occurred.
It is neither expected nor realized profit, and never authorizes trading.
Queue fills, future hedge depth, USD/USDT conversion, funding, and account fees
need separate verification.
"""

import argparse
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path
from statistics import median
from urllib.parse import quote
from urllib.request import Request, urlopen


def fetch(url, payload=None):
    request = Request(url, data=json.dumps(payload).encode() if payload else None,
                      headers={"Content-Type": "application/json"} if payload else {})
    with urlopen(request, timeout=8) as response:
        return json.load(response)


def vwap(levels, quantity):
    remaining = quantity
    cost = Decimal(0)
    for price_text, size_text in levels:
        price, size = Decimal(price_text), Decimal(size_text)
        taken = min(remaining, size)
        cost += taken * price
        remaining -= taken
        if remaining <= 0:
            return cost / quantity
    return None


def sample(pool, market, hedge_symbol, hedge_venue, clip, taker_fee, maker_fee,
           buffer, quantity_step, tick_size, inside_bps):
    arcus_url = f"https://api.arcus.xyz/v1/l2OrderBook/{quote(market)}?nLevels=5"
    started = time.monotonic_ns()
    arcus_future = pool.submit(fetch, arcus_url)
    if hedge_venue == "binance":
        hedge_url = f"https://fapi.binance.com/fapi/v1/depth?symbol={quote(hedge_symbol)}&limit=20"
        hedge_future = pool.submit(fetch, hedge_url)
    else:
        hedge_future = pool.submit(fetch, "https://api.hyperliquid.xyz/info",
                                   {"type": "l2Book", "coin": hedge_symbol})
    arcus, hedge = arcus_future.result(), hedge_future.result()
    if hedge_venue == "hyperliquid":
        hedge = {"bids": [[level["px"], level["sz"]] for level in hedge["levels"][0]],
                 "asks": [[level["px"], level["sz"]] for level in hedge["levels"][1]],
                 "T": hedge["time"]}
    elapsed_ms = (time.monotonic_ns() - started) / 1e6
    arcus_bid = Decimal(arcus["bids"][0][0])
    arcus_ask = Decimal(arcus["asks"][0][0])
    hedge_bid = Decimal(hedge["bids"][0][0])
    hedge_ask = Decimal(hedge["asks"][0][0])
    quantity = (clip / ((arcus_bid + arcus_ask) / 2) // quantity_step) * quantity_step
    if quantity <= 0:
        raise ValueError("clip is below one executable quantity step")
    source_gap_ms = abs(int(arcus["timestamp"]) // 1000 - int(hedge["T"]))
    row = {
        "arcus_source_us": arcus["timestamp"], "hedge_source_ms": hedge["T"],
        "source_gap_ms": source_gap_ms, "request_elapsed_ms": round(elapsed_ms, 1),
        "arcus_bid": str(arcus_bid), "arcus_ask": str(arcus_ask),
        "hedge_bid": str(hedge_bid), "hedge_ask": str(hedge_ask),
    }
    for name, maker_price, hedge_levels, sign in (
        ("maker_sell_hedge_buy", arcus_ask, hedge["asks"], 1),
        ("maker_buy_hedge_sell", arcus_bid, hedge["bids"], -1),
    ):
        hedge_price = vwap(hedge_levels, quantity)
        if hedge_price is None:
            row[name] = {"status": "INSUFFICIENT_HEDGE_DEPTH"}
            continue
        gross = sign * (maker_price - hedge_price) / maker_price * Decimal(10_000)
        net = gross - taker_fee - maker_fee - buffer
        row[name] = {
            "status": "PRICE_SCREEN_ONLY" if source_gap_ms <= 1000 else "SOURCE_TIMES_APART",
            "quantity": str(quantity), "hedge_vwap": str(hedge_price),
            "gross_bps": round(float(gross), 3),
            "entry_cash_spread_after_fee_bps": round(float(net), 3),
        }
    # A hedge leaves equal and opposite perp positions. Both Arcus maker sides
    # must fill to finish a flat cycle; the entry cash spread is not PnL.
    hedge_buy = vwap(hedge["asks"], quantity)
    hedge_sell = vwap(hedge["bids"], quantity)
    if hedge_buy is not None and hedge_sell is not None:
        gross_cycle = (arcus_ask - arcus_bid + hedge_sell - hedge_buy) / arcus_ask * Decimal(10_000)
        row["static_flat_cycle"] = {
            "status": "PRICE_SCREEN_ONLY" if source_gap_ms <= 1000 else "SOURCE_TIMES_APART",
            "gross_bps": round(float(gross_cycle), 3),
            "after_two_hedge_fees_and_buffers_bps": round(float(gross_cycle - 2 * (taker_fee + maker_fee + buffer)), 3),
            "both_arcus_sides_must_fill": True,
        }
        if tick_size > 0 and inside_bps > 0:
            bid_inside = ((arcus_bid * (1 + inside_bps / Decimal(10_000)) / tick_size)
                          .to_integral_value(rounding=ROUND_FLOOR) * tick_size)
            ask_inside = ((arcus_ask * (1 - inside_bps / Decimal(10_000)) / tick_size)
                          .to_integral_value(rounding=ROUND_CEILING) * tick_size)
            if arcus_bid < bid_inside < ask_inside < arcus_ask:
                inside_gross = (ask_inside - bid_inside + hedge_sell - hedge_buy) / arcus_ask * Decimal(10_000)
                row["inside_flat_cycle"] = {
                    "status": row["static_flat_cycle"]["status"],
                    "maker_bid": str(bid_inside), "maker_ask": str(ask_inside),
                    "quantity": str(quantity),
                    "after_two_hedge_fees_and_buffers_bps": round(float(inside_gross - 2 * (taker_fee + maker_fee + buffer)), 3),
                    "queue_priority_persistence": "UNKNOWN",
                }
    return row


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--market", required=True)
    parser.add_argument("--hedge-symbol", required=True)
    parser.add_argument("--hedge-venue", choices=("binance", "hyperliquid"), default="binance")
    parser.add_argument("--samples", type=int, default=30)
    parser.add_argument("--interval-seconds", type=float, default=1)
    parser.add_argument("--clip-usd", type=Decimal, default=Decimal(25))
    parser.add_argument("--hedge-taker-fee-bps", type=Decimal, default=Decimal(5))
    parser.add_argument("--arcus-maker-fee-bps", type=Decimal, default=Decimal(0))
    parser.add_argument("--execution-buffer-bps", type=Decimal, default=Decimal(1))
    parser.add_argument("--quantity-step", type=Decimal, default=Decimal("0.00000001"))
    parser.add_argument("--arcus-tick-size", type=Decimal, default=Decimal(0))
    parser.add_argument("--inside-bps", type=Decimal, default=Decimal(0))
    args = parser.parse_args()
    if (args.samples < 1 or args.interval_seconds < 0 or args.clip_usd <= 0
            or args.quantity_step <= 0 or args.arcus_tick_size < 0 or args.inside_bps < 0):
        parser.error("invalid sampling, clip, size-step, tick, or inside-price argument")
    root = Path(os.environ.get("CRYPTO_RESEARCH_DATA_ROOT", r"E:\CryptoResearchDataLake"))
    if not root.exists():
        parser.error(f"research data root does not exist: {root}")
    run = f"xemm_{args.market.lower().replace('-', '_')}_{args.hedge_venue}_{time.time_ns()}"
    raw_path = root / "bronze" / "arcus_mm" / f"{run}.jsonl"
    result_path = root / "gold" / "arcus_mm" / f"{run}.json"
    raw_path.parent.mkdir(parents=True, exist_ok=True)
    result_path.parent.mkdir(parents=True, exist_ok=True)
    rows = []
    with ThreadPoolExecutor(max_workers=2) as pool, raw_path.open("w", encoding="utf-8") as raw:
        for index in range(args.samples):
            try:
                row = sample(pool, args.market, args.hedge_symbol, args.hedge_venue, args.clip_usd,
                             args.hedge_taker_fee_bps, args.arcus_maker_fee_bps,
                             args.execution_buffer_bps, args.quantity_step,
                             args.arcus_tick_size, args.inside_bps)
            except Exception as exc:
                row = {"error": str(exc)}
            rows.append(row)
            raw.write(json.dumps(row, ensure_ascii=False) + "\n")
            raw.flush()
            if index + 1 < args.samples:
                time.sleep(args.interval_seconds)
    sides = {}
    for side in ("maker_sell_hedge_buy", "maker_buy_hedge_sell"):
        values = [row[side]["entry_cash_spread_after_fee_bps"] for row in rows
                  if row.get(side, {}).get("status") == "PRICE_SCREEN_ONLY"]
        sides[side] = {"valid_snapshots": len(values), "positive_entry_cash_spread_snapshots": sum(v > 0 for v in values),
                       "median_entry_cash_spread_after_fee_bps": median(values) if values else None,
                       "min_entry_cash_spread_after_fee_bps": min(values) if values else None}
    cycles = [row["static_flat_cycle"]["after_two_hedge_fees_and_buffers_bps"] for row in rows
              if row.get("static_flat_cycle", {}).get("status") == "PRICE_SCREEN_ONLY"]
    inside_cycles = [row["inside_flat_cycle"]["after_two_hedge_fees_and_buffers_bps"] for row in rows
                     if row.get("inside_flat_cycle", {}).get("status") == "PRICE_SCREEN_ONLY"]
    report = {
        "status": "COUNTERFACTUAL_BOOK_SCREEN_NO_TRADE_ADMISSION",
        "profitability_status": "UNKNOWN",
        "expected_net_bps": None,
        "realized_net_pnl": None,
        "observed_own_maker_fills": None,
        "observed_complete_cycles": None,
        "market": args.market,
        "hedge_symbol": args.hedge_symbol, "hedge_venue": args.hedge_venue,
        "clip_usd": str(args.clip_usd),
        "assumed_hedge_taker_fee_bps": str(args.hedge_taker_fee_bps),
        "assumed_arcus_maker_fee_bps": str(args.arcus_maker_fee_bps),
        "execution_buffer_bps": str(args.execution_buffer_bps),
        "quantity_step": str(args.quantity_step), "arcus_tick_size": str(args.arcus_tick_size),
        "inside_bps_per_side": str(args.inside_bps),
        "fx_funding_queue_fill_and_account_access": "UNKNOWN",
        "static_flat_cycle": {"valid_snapshots": len(cycles),
                              "counterfactual_positive_price_snapshots": sum(v > 0 for v in cycles),
                              "median_after_fee_bps": median(cycles) if cycles else None,
                              "interpretation": "Counterfactual: two future Arcus maker fills and two external hedges at one snapshot's prices. This is not cycle PnL or EV."},
        "inside_flat_cycle": {"valid_snapshots": len(inside_cycles),
                              "counterfactual_positive_price_snapshots": sum(v > 0 for v in inside_cycles),
                              "median_after_fee_bps": median(inside_cycles) if inside_cycles else None,
                              "min_after_fee_bps": min(inside_cycles) if inside_cycles else None,
                              "interpretation": "Counterfactual tick-rounded quotes at one snapshot. Future queue priority, maker fills, hedge prices, funding, and PnL are unknown."},
        "requested_snapshots": args.samples, "sides": sides,
        "raw_file": str(raw_path),
    }
    result_path.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps({**report, "report_file": str(result_path)}, indent=2))


if __name__ == "__main__":
    main()
