#!/usr/bin/env python3
"""Audit Arcus MM run journals for fill-rate and post-fill markout evidence.

The report intentionally leaves fill probability and net EV unknown when the
order lifecycle, fill payload, or exit-cost evidence is missing.
"""
from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from decimal import Decimal, InvalidOperation
from pathlib import Path


HORIZONS_SEC = (1, 5, 30, 300)
TERMINAL = {"FILLED", "CANCELED", "CANCELLED", "REJECTED"}


def read_rows(path: Path) -> list[dict]:
    rows = []
    with path.open("r", encoding="utf-8-sig") as stream:
        for line_no, line in enumerate(stream, 1):
            try:
                row = json.loads(line)
                if isinstance(row, dict):
                    rows.append(row)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{line_no}: invalid JSON: {exc}") from exc
    return rows


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def analyze(path: Path) -> dict:
    rows = read_rows(path)
    if rows and rows[0].get("kind") == "ACCOUNT_FILL_SNAPSHOT":
        unique = {}
        for row in rows:
            trade_id = row.get("trade_id")
            if trade_id:
                unique.setdefault(str(trade_id), row)
        signed_qty, signed_cash, fees, notional = Decimal(0), Decimal(0), Decimal(0), Decimal(0)
        for row in unique.values():
            try:
                qty, price = Decimal(str(row["quantity"])), Decimal(str(row["price"]))
                fee = Decimal(str(row.get("fee_paid") or "0"))
            except (KeyError, InvalidOperation):
                continue
            sign = Decimal(1) if row.get("side") == "BUY" else Decimal(-1)
            signed_qty += sign * qty
            signed_cash += sign * qty * price
            fees += fee
            notional += qty * price
        complete = signed_qty == 0
        gross = -signed_cash if complete else None
        return {
            "evidence_type": "ACCOUNT_FILL_SNAPSHOT",
            "market": rows[0].get("market"), "deduplicated_fill_count": len(unique),
            "unique_orders": len({str(row.get("order_ref")) for row in unique.values()}),
            "signed_fill_quantity": str(signed_qty), "fill_notional": str(notional),
            "actual_fees": str(fees),
            "effective_fee_bps": str(fees / notional * Decimal(10000)) if notional else None,
            "gross_realized_pnl": str(gross) if gross is not None else None,
            "net_realized_pnl_ex_funding": str(gross - fees) if gross is not None else None,
            "status": "FLAT_FILL_WINDOW; LINEAR_CONTRACT_ASSUMPTION" if complete else "INCOMPLETE_FILL_WINDOW; PNL_UNKNOWN",
            "limitations": ["excludes funding and any fills outside the API recent-fill window",
                            "gross PnL assumes Arcus linear base-quantity contracts"],
        }
    kinds = Counter(str(row.get("kind", "(summary/unknown)")) for row in rows)
    starts = [r for r in rows if r.get("kind") == "START"]
    summary = next((r for r in reversed(rows) if "run_id" in r and "status" in r), {})
    market = (starts[0].get("market") if starts else None) or summary.get("market")
    orders = {}
    order_ids = {}
    fills = []
    seen_fill_ids = set()
    observations = []
    for row in rows:
        kind = row.get("kind")
        if kind in {"ALO_SUBMITTED", "ALO_MODIFY_SUBMITTED"}:
            client = row.get("client_id")
            if client:
                order = orders.setdefault(client, {"terminal": None, "fill_qty": 0.0, "submits": 0,
                                                   "first_ts": None, "terminal_ts": None,
                                                   "first_fill_ts": None, "side": None, "layer": None})
                order["submits"] += 1
                order["first_ts"] = order["first_ts"] or number(row.get("at_epoch_ns"))
                order["side"] = row.get("side") or order["side"]
                order["layer"] = row.get("layer") or order["layer"]
                if row.get("order_id"):
                    order_ids[str(row["order_id"])] = client
        if kind == "ACCOUNT_EVENT":
            channel = row.get("channel")
            raw_contents = row.get("contents") or {}
            if isinstance(raw_contents, list):
                contents = raw_contents
            elif isinstance(raw_contents, dict):
                contents = raw_contents.get("fills") if channel == "userFills" and isinstance(raw_contents.get("fills"), list) else [raw_contents]
            else:
                contents = []
            for content in contents:
                if not isinstance(content, dict):
                    continue
                order_client = content.get("clientId") or order_ids.get(str(content.get("orderId", "")))
                if channel == "orders" and order_client:
                    status = str(content.get("status", "")).upper()
                    if status in TERMINAL:
                        order = orders.setdefault(order_client, {"terminal": None, "fill_qty": 0.0, "submits": 0,
                                                                 "first_ts": None, "terminal_ts": None,
                                                                 "first_fill_ts": None, "side": None, "layer": None})
                        order["terminal"] = status
                        order["terminal_ts"] = number(row.get("at_epoch_ns"))
                if channel == "userFills" and row.get("event_type") == "channel_data" and content.get("tradeId"):
                    trade_id = str(content["tradeId"])
                    if trade_id in seen_fill_ids:
                        continue
                    qty, price = number(content.get("size")), number(content.get("price"))
                    fee = number(content.get("feePaid", content.get("fee")))
                    client = content.get("clientId") or order_ids.get(str(content.get("orderId", "")))
                    if client not in orders:
                        continue
                    seen_fill_ids.add(trade_id)
                    fill = {"client_id": client, "trade_id": content.get("tradeId"),
                            "side": content.get("side"), "qty": qty, "price": price,
                            "fee": fee, "ts": number(row.get("at_epoch_ns"))}
                    fills.append(fill)
                    if fill["client_id"] and qty is not None:
                        order = orders.setdefault(fill["client_id"], {"terminal": None, "fill_qty": 0.0, "submits": 0,
                                                                        "first_ts": None, "terminal_ts": None,
                                                                        "first_fill_ts": None, "side": None, "layer": None})
                        order["fill_qty"] += qty
                        order["first_fill_ts"] = order["first_fill_ts"] or fill["ts"]
        if kind == "QUOTE_DECISION" and number(row.get("mid")) is not None:
            observations.append((number(row.get("at_epoch_ns")), number(row.get("mid"))))

    observations = sorted((t, mid) for t, mid in observations if t is not None)
    closed = [o for o in orders.values() if o["terminal"] in TERMINAL]
    fill_rate = (sum(o["fill_qty"] > 0 for o in closed) / len(closed)) if closed else None
    fill_probability = {}
    for side in ("BUY", "SELL"):
        for layer in (1, 2, 3):
            for horizon in HORIZONS_SEC:
                eligible, successes = 0, 0
                horizon_ns = horizon * 1_000_000_000
                for order in closed:
                    if order["side"] != side or order["layer"] != layer or order["first_ts"] is None or order["terminal_ts"] is None:
                        continue
                    filled_by_horizon = order["first_fill_ts"] is not None and order["first_fill_ts"] - order["first_ts"] <= horizon_ns
                    observed_through_horizon = order["terminal_ts"] - order["first_ts"] >= horizon_ns
                    if filled_by_horizon or observed_through_horizon:
                        eligible += 1
                        successes += int(filled_by_horizon)
                if eligible:
                    p = successes / eligible
                    z = 1.96
                    den = 1 + z*z/eligible
                    center = (p + z*z/(2*eligible)) / den
                    half = z * ((p*(1-p)/eligible + z*z/(4*eligible*eligible)) ** 0.5) / den
                    fill_probability[f"{side}_L{layer}_{horizon}s"] = {
                        "fills_by_horizon": successes, "eligible_completed_quotes": eligible,
                        "estimate": p, "wilson_95pct": [max(0.0, center-half), min(1.0, center+half)],
                        "status": "PRELIMINARY" if eligible >= 30 else "INSUFFICIENT_SAMPLE",
                    }
    markouts = defaultdict(list)
    for fill in fills:
        if fill["side"] not in {"BUY", "SELL"} or fill["price"] is None or fill["qty"] is None or fill["ts"] is None:
            continue
        direction = 1 if fill["side"] == "BUY" else -1
        notional = fill["qty"] * fill["price"]
        fee_bps = (fill["fee"] / notional * 10_000) if fill["fee"] is not None and notional else None
        for horizon in HORIZONS_SEC:
            target = fill["ts"] + horizon * 1_000_000_000
            future = next((mid for ts, mid in observations if ts >= target), None)
            if future is None:
                continue
            gross = direction * (future - fill["price"]) / fill["price"] * 10_000
            markouts[horizon].append({"gross_bps": gross,
                                      "after_entry_fee_bps": gross - fee_bps if fee_bps is not None else None})

    payload_coverage = len(seen_fill_ids)
    result = {
        "run_id": summary.get("run_id", path.parent.name), "market": market,
        "status": summary.get("status"), "duration_secs": summary.get("duration_secs"),
        "event_counts": dict(sorted(kinds.items())),
        "order_lifecycle": {"unique_client_ids": len(orders), "terminal_orders": len(closed),
                            "censored_or_unknown_orders": len(orders) - len(closed),
                            "observed_fill_rate": fill_rate,
                            "fill_rate_status": "ESTIMABLE_FROM_TERMINAL_ORDER_AND_FILL_EVENTS" if closed else "UNKNOWN_NO_COMPLETE_ORDER_LIFECYCLES"},
        "fill_probability_by_side_layer_horizon": fill_probability or "UNKNOWN_NO_COMPLETED_ORDER_LIFECYCLES",
        "fill_evidence": {"fill_events": len(fills), "payload_linked_to_trade_id": payload_coverage,
                          "markout_samples": {str(h): len(markouts[h]) for h in HORIZONS_SEC}},
        "mean_markout_bps": {str(h): {
            "gross": sum(x["gross_bps"] for x in xs) / len(xs),
            "after_entry_fee": (sum(x["after_entry_fee_bps"] for x in xs if x["after_entry_fee_bps"] is not None)
                                / sum(x["after_entry_fee_bps"] is not None for x in xs)
                                if any(x["after_entry_fee_bps"] is not None for x in xs) else None),
        } for h, xs in markouts.items() if xs},
        "expected_net_ev": "UNKNOWN_EXIT_COST_AND_CALIBRATED_FILL_MODEL_REQUIRED",
        "limitations": ["post-fill markout is not round-trip realized PnL",
                        "aggregate L2 queue-ahead is an estimate, not exchange queue position",
                        "probability calibration requires completed, linked order episodes and independent samples"],
    }
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("paths", nargs="*", type=Path,
                        help="run directories or controlled_events.jsonl files; defaults to the local Arcus data lake")
    parser.add_argument("--root", type=Path, default=Path(r"E:\CryptoResearchDataLake\_work\arcus_mm"))
    args = parser.parse_args()
    paths = args.paths or sorted(args.root.glob("run_*/controlled_events.jsonl"))
    files = [p / "controlled_events.jsonl" if p.is_dir() else p for p in paths]
    reports = [analyze(p) for p in files if p.is_file()]
    print(json.dumps({"runs": reports, "runs_found": len(reports)}, indent=2))
    return 0 if reports else 2


if __name__ == "__main__":
    raise SystemExit(main())
