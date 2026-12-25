#!/usr/bin/env python3
"""Join Arcus quote intents, authoritative order states, and public prints.

Public touches are queue opportunities, never counted as account fills.
Fill hazards describe the observed policy and quote exposure, not a fitted
GLFT arrival curve or a forward fill probability.
"""

from __future__ import annotations

import argparse
import json
from collections import Counter, defaultdict
from pathlib import Path
from statistics import median


def decimal_number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def analyze(paths: list[Path]) -> dict:
    quotes: dict[str, dict] = {}
    public_prints: list[dict] = []
    own_prints: dict[tuple[str, str], str] = {}
    seen_prints: set[tuple[str, str]] = set()
    for path in paths:
        last_book = None
        for line in path.open(encoding="utf-8"):
            row = json.loads(line)
            kind = row.get("kind")
            if kind == "QUOTE_DECISION":
                last_book = row
            elif kind == "ALO_SUBMITTED":
                cid = row.get("client_id")
                if not cid:
                    continue
                touch = (last_book or {}).get("best_bid" if row.get("side") == "BUY" else "best_ask") or {}
                quotes[cid] = {
                    "run": path.name, "side": row.get("side"), "purpose": row.get("purpose"),
                    "layer": row.get("layer"), "price": decimal_number(row.get("price")),
                    "quantity": decimal_number(row.get("quantity")),
                    "queue_ahead": decimal_number(row.get("queue_ahead_estimate")),
                    "modifications": 0,
                    "price_events": [(row.get("at_epoch_ns"), decimal_number(row.get("price")))],
                    "submitted_ns": row.get("at_epoch_ns"), "touch_price": decimal_number(touch.get("price")),
                    "open_ns": None, "terminal_ns": None, "terminal_state": None,
                    "filled_quantity": 0.0, "public_touch": False, "strict_through": False,
                    "public_at_price_quantity": 0.0,
                }
            elif kind == "ALO_MODIFY_SUBMITTED":
                quote = quotes.get(row.get("client_id"))
                if quote is not None:
                    quote["modifications"] += 1
            elif kind == "ACCOUNT_EVENT":
                event = row.get("contents") or {}
                if row.get("channel") == "userFills":
                    for fill in event.get("fills", [event]):
                        if fill.get("tradeId") and fill.get("clientId"):
                            own_prints[(path.name, str(fill["tradeId"]))] = fill["clientId"]
                quote = quotes.get(event.get("clientId"))
                if quote is None:
                    continue
                state = event.get("state") or event.get("status")
                timestamp = row.get("at_epoch_ns")
                event_price = decimal_number(event.get("price"))
                if event_price is not None and timestamp is not None:
                    quote["price_events"].append((timestamp, event_price))
                if state in ("OPEN", "PARTIALLY_FILLED") and quote["open_ns"] is None:
                    quote["open_ns"] = timestamp
                filled = decimal_number(event.get("filledSize"))
                if filled is not None:
                    quote["filled_quantity"] = max(quote["filled_quantity"], filled)
                if state in ("FILLED", "CANCELED", "CANCELLED", "REJECTED"):
                    quote["terminal_ns"] = timestamp
                    quote["terminal_state"] = state
            elif kind == "PUBLIC_TRADE":
                trade_id = row.get("trade_id")
                key = (path.name, str(trade_id))
                if not trade_id or key in seen_prints:
                    continue
                seen_prints.add(key)
                price = decimal_number(row.get("price"))
                quantity = decimal_number(row.get("quantity"))
                if price is not None and quantity is not None:
                    public_prints.append({"run": path.name, "ns": row.get("at_epoch_ns"),
                                          "trade_id": str(trade_id), "side": row.get("side"),
                                          "price": price, "quantity": quantity})

    for trade in public_prints:
        # Arcus may deliver the account FILLED/terminal event before the same
        # public print on another channel. Match its tradeId before applying
        # the receive-time OPEN interval to unrelated public prints.
        own_client = own_prints.get((trade["run"], trade["trade_id"]))
        own_quote = quotes.get(own_client) if own_client else None
        if own_quote is not None and own_quote["run"] == trade["run"]:
            own_quote["public_touch"] = True
        for quote in quotes.values():
            if quote["run"] != trade["run"] or quote["open_ns"] is None:
                continue
            if not quote["open_ns"] <= trade["ns"] < (quote["terminal_ns"] or float("inf")):
                continue
            if quote["side"] == trade["side"]:
                continue
            observed_prices = [price for timestamp, price in quote["price_events"]
                               if timestamp is not None and timestamp <= trade["ns"] and price is not None]
            if not observed_prices:
                continue
            price = observed_prices[-1]
            touched = trade["price"] <= price if quote["side"] == "BUY" else trade["price"] >= price
            if touched:
                quote["public_touch"] = True
                quote["strict_through"] |= trade["price"] != price
                if trade["price"] == price:
                    quote["public_at_price_quantity"] += trade["quantity"]

    grouped: dict[str, list[dict]] = defaultdict(list)
    for quote in quotes.values():
        grouped[f"{quote['side']}_{quote['purpose']}"].append(quote)
        grouped[f"{quote['side']}_{quote['purpose']}_L{quote['layer']}"].append(quote)
    summary = {}
    for key, items in grouped.items():
        lifetimes = [(q["terminal_ns"] - q["open_ns"]) / 1e9 for q in items
                     if q["open_ns"] is not None and q["terminal_ns"] is not None]
        sent_lifetimes = [(q["terminal_ns"] - q["submitted_ns"]) / 1e9 for q in items
                          if q["submitted_ns"] is not None and q["terminal_ns"] is not None]
        exposure_seconds = sum(lifetimes)
        filled_orders = sum(q["filled_quantity"] > 0 for q in items)
        queue_ahead = [q["queue_ahead"] for q in items if q["queue_ahead"] is not None]
        summary[key] = {
            "submitted": len(items), "states": dict(Counter(q["terminal_state"] or "UNRESOLVED" for q in items)),
            "confirmed_open": sum(q["open_ns"] is not None for q in items),
            "filled_orders": filled_orders,
            "filled_quantity": round(sum(q["filled_quantity"] for q in items), 9),
            "modified_orders": sum(q["modifications"] > 0 for q in items),
            "modification_count": sum(q["modifications"] for q in items),
            "median_initial_queue_ahead_units": round(median(queue_ahead), 6) if queue_ahead else None,
            "observed_quote_exposure_s": round(exposure_seconds, 4),
            "descriptive_fills_per_hour_exposure": round(3600 * filled_orders / exposure_seconds, 4)
            if exposure_seconds else None,
            "zero_fill_95pct_upper_per_hour_exposure": round(3600 * 3 / exposure_seconds, 4)
            if exposure_seconds and not filled_orders else None,
            "public_touch_while_open": sum(q["public_touch"] for q in items),
            "strict_through_while_open": sum(q["strict_through"] for q in items),
            "median_open_lifetime_s": round(median(lifetimes), 4) if lifetimes else None,
            "median_submit_to_terminal_s": round(median(sent_lifetimes), 4) if sent_lifetimes else None,
        }
    return {"schema": "arcus-quote-lifecycle-v2", "runs": [str(p) for p in paths],
            "account_quote_count": len(quotes), "unique_public_prints": len(public_prints),
            "groups": summary,
            "interpretation": "Authoritative filledSize is an account fill. Fill/exposure is descriptive for this changing quote policy, not a calibrated arrival curve. Public touch/through is only an observed queue opportunity; zero fills has a finite uncertainty bound."}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("audit", type=Path, nargs="+")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = analyze(args.audit)
    rendered = json.dumps(report, indent=2, ensure_ascii=False)
    if args.output:
        args.output.write_text(rendered + "\n", encoding="utf-8")
    else:
        print(rendered)


if __name__ == "__main__":
    main()
