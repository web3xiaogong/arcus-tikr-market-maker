#!/usr/bin/env python3
"""Retrospective HYPE inventory-hedge screen from Arcus fills and Lighter 1m candles.

This is a price-path proxy, not an executable hedge backtest. The same-minute
close is known only after the Arcus fill, while candle high/low bound the
unknown contemporaneous Lighter trade price without proving available depth.
"""

import argparse
import json
import time
from pathlib import Path
from urllib.request import urlopen


def fetch_json(url):
    with urlopen(url, timeout=20) as response:
        value = json.load(response)
    return json.loads(value) if isinstance(value, str) else value


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--cycles", type=Path, required=True)
    parser.add_argument("--data-root", type=Path, required=True)
    args = parser.parse_args()
    data = json.loads(args.cycles.read_text(encoding="utf-8"))
    cycles = [cycle for run in data["runs"] for cycle in run["cycles"]]
    start = min(c["entry_timestamp_micros"] for c in cycles) // 60_000_000 * 60_000
    end = (max(c["exit_timestamp_micros"] for c in cycles) // 60_000_000 + 2) * 60_000
    url = ("https://mainnet.zklighter.elliot.ai/api/v1/candles"
           f"?market_id=24&resolution=1m&start_timestamp={start}"
           f"&end_timestamp={end}&count_back=0")
    result = fetch_json(url)
    candles = result.get("c", [])
    if result.get("code") != 200 or not candles:
        raise RuntimeError(f"Lighter candles unavailable: {result.get('code')}")
    by_minute = {int(c["t"]): c for c in candles}
    bronze = args.data_root / "bronze" / "arcus_mm"
    gold = args.data_root / "gold" / "arcus_mm"
    bronze.mkdir(parents=True, exist_ok=True)
    gold.mkdir(parents=True, exist_ok=True)
    suffix = str(time.time_ns())
    raw_path = bronze / f"hype_lighter_1m_{suffix}.json"
    raw_path.write_text(json.dumps({"url": url, "retrieved_at_epoch_ns": time.time_ns(),
                                    "response": result}, ensure_ascii=False, indent=2), encoding="utf-8")
    rows = []
    for cycle in cycles:
        entry_minute = cycle["entry_timestamp_micros"] // 60_000_000 * 60_000
        exit_minute = cycle["exit_timestamp_micros"] // 60_000_000 * 60_000
        entry, exit_ = by_minute.get(entry_minute), by_minute.get(exit_minute)
        if entry is None or exit_ is None:
            raise RuntimeError(f"Lighter candle missing at {entry_minute} or {exit_minute}")
        buy = cycle["entry_side"] == "BUY"
        arcus_entry = float(cycle["entry_price"])
        quantity = float(cycle["entry_notional_usd"]) / arcus_entry
        arcus_net = float(cycle["net_usd"])
        direction = -1 if buy else 1  # Lighter hedge PnL = direction * Lighter price change.
        proxy = direction * (float(exit_["c"]) - float(entry["c"])) * quantity
        bounds = [direction * (b - a) * quantity
                  for a in (float(entry["l"]), float(entry["h"]))
                  for b in (float(exit_["l"]), float(exit_["h"]))]
        rows.append({"entry_side": cycle["entry_side"], "arcus_entry": arcus_entry,
                     "arcus_exit": float(cycle["exit_price"]),
                     "arcus_entry_notional_usd": float(cycle["entry_notional_usd"]),
                     "arcus_realized_net_usd": arcus_net,
                     "lighter_entry_minute_ms": entry_minute, "lighter_exit_minute_ms": exit_minute,
                     "lighter_entry_candle": entry, "lighter_exit_candle": exit_,
                     "hedge_proxy_usd": proxy,
                     "hedge_proxy_low_usd": min(bounds), "hedge_proxy_high_usd": max(bounds),
                     "combined_mid_proxy_usd": arcus_net + proxy})
    notional = sum(row["arcus_entry_notional_usd"] for row in rows)
    arcus_net = sum(row["arcus_realized_net_usd"] for row in rows)
    hedge_mid = sum(row["hedge_proxy_usd"] for row in rows)
    scenarios = {}
    # Round-trip hedge crossing/fee/slippage in bps of each entry notional.
    for roundtrip_cost_bps in (0, 1, 2, 4, 6):
        net = arcus_net + hedge_mid - notional * roundtrip_cost_bps / 10_000
        scenarios[str(roundtrip_cost_bps)] = {"net_usd": net, "net_bps": net / notional * 10_000}
    report = {"schema": "arcus-lighter-candle-hedge-proxy-v1", "market": "HYPE-USD / HYPE perp",
              "lighter_market_id": 24, "cycles": len(rows), "entry_notional_usd": notional,
              "arcus_realized_net_usd": arcus_net, "arcus_realized_net_bps": arcus_net / notional * 10_000,
              "lighter_mid_hedge_proxy_usd": hedge_mid,
              "combined_mid_proxy_bps_before_hedge_cost": (arcus_net + hedge_mid) / notional * 10_000,
              "combined_proxy_bps_by_roundtrip_hedge_cost": scenarios,
              "candle_range_combined_bps": [
                  (arcus_net + sum(row["hedge_proxy_low_usd"] for row in rows)) / notional * 10_000,
                  (arcus_net + sum(row["hedge_proxy_high_usd"] for row in rows)) / notional * 10_000],
              "assumptions": ["same-minute Lighter close is a retrospective proxy with lookahead relative to Arcus fill",
                              "candle high/low gives an uncertainty range, not executable bid/ask prices",
                              "hedge would require two additional executions, account-specific fees, sufficient depth, funding and recovery from one-leg failure",
                              "Arcus cash PnL is authoritative only for the observed unhedged cycles"],
              "raw_lighter_candles": str(raw_path), "rows": rows}
    path = gold / f"hype_lighter_hedge_proxy_{suffix}.json"
    path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(json.dumps({"report": str(path), "cycles": len(rows),
                      "arcus_net_bps": report["arcus_realized_net_bps"],
                      "combined_mid_proxy_bps": report["combined_mid_proxy_bps_before_hedge_cost"],
                      "cost_scenarios": scenarios,
                      "candle_range_combined_bps": report["candle_range_combined_bps"]}, indent=2))


if __name__ == "__main__":
    main()
