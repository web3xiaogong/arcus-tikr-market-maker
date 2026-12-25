#!/usr/bin/env python3
"""Describe Arcus own-quote fill exposure and linked whole-inventory outcomes.

Each accepted OPEN price is a new exposure segment. Exchange-confirmed fills,
not public trade touches, determine whether it filled. This is a descriptive
small-sample analysis, not a live admission model or independent backtest.
"""

import argparse
import bisect
import json
from collections import defaultdict
from decimal import Decimal
from pathlib import Path

from analyze_arcus_fill_cycles import cycles_for


def number(value):
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def prior(rows, times, timestamp):
    index = bisect.bisect_right(times, timestamp) - 1
    if index < 0 or timestamp - times[index] > 1_000_000_000:
        return None
    return rows[index]


def new_fills(acceptance):
    before = {str(row["trade_id"]) for row in acceptance["preflight_before"]["recent_fills"]}
    return [row for row in acceptance["preflight_after"]["recent_fills"]
            if str(row.get("trade_id")) not in before]


def context(decision, feature, side, price, queue_units):
    touch = number((decision or {}).get("best_bid" if side == "BUY" else "best_ask", {}).get("price"))
    other = number((decision or {}).get("best_ask" if side == "BUY" else "best_bid", {}).get("price"))
    mid = (touch + other) / 2 if touch and other else None
    distance = ((touch - price) if side == "BUY" else (price - touch)) * 10000 / mid if mid else None
    spread = abs(touch - other) * 10000 / mid if mid else None
    sigma = number((feature or {}).get("volatility_1s_bps"))
    flow = number((feature or {}).get("bid_markout_bps" if side == "BUY" else "ask_markout_bps"))
    return {"distance_from_best_bps": distance, "spread_bps": spread,
            "queue_ahead_usd": queue_units * price if queue_units is not None else None,
            "volatility_1s_bps": sigma, "pre_open_flow_markout_bps": flow}


def segments_for(path, acceptance):
    rows = [json.loads(line) for line in path.open(encoding="utf-8") if line.strip()]
    decisions = [row for row in rows if row.get("kind") == "QUOTE_DECISION"]
    features = [row for row in rows if row.get("kind") == "ENTRY_FLOW_EVIDENCE"]
    decision_times = [row["at_epoch_ns"] for row in decisions]
    feature_times = [row["at_epoch_ns"] for row in features]
    public_trades = {}
    quote_level_changes = defaultdict(list)
    for row in rows:
        if row.get("kind") == "PUBLIC_TRADE" and row.get("trade_id") is not None:
            public_trades[str(row["trade_id"])] = row
        elif row.get("kind") == "OWN_QUOTE_LEVEL_CHANGE":
            for quote in row.get("quotes") or []:
                if quote.get("client_id"):
                    quote_level_changes[quote["client_id"]].append(
                        (row["at_epoch_ns"], number(quote.get("quote_price")),
                         number(quote.get("visible_at_quote_price"))))
    run = acceptance["live_report"]["run_id"]
    intents = defaultdict(list)
    active = {}
    segments = []
    for row in rows:
        kind = row.get("kind")
        timestamp = row.get("at_epoch_ns")
        if not isinstance(timestamp, int):
            continue
        if kind in ("ALO_SUBMITTED", "ALO_MODIFY_SUBMITTED"):
            client = row.get("client_id")
            price = number(row.get("price" if kind == "ALO_SUBMITTED" else "new_price"))
            queue = number(row.get("queue_ahead_estimate" if kind == "ALO_SUBMITTED" else "new_queue_ahead_estimate"))
            quantity = number(row.get("quantity" if kind == "ALO_SUBMITTED" else "new_quantity"))
            if client and price is not None:
                intents[client].append((timestamp, price, queue, row.get("purpose"), quantity))
        if kind != "ACCOUNT_EVENT" or row.get("channel") != "orders":
            continue
        order = row.get("contents") or {}
        client = order.get("clientId")
        price = number(order.get("price"))
        if not client or price is None or client not in intents:
            continue
        state = order.get("state") or order.get("status")
        if state in ("OPEN", "PARTIALLY_FILLED"):
            current = active.get(client)
            if current is not None and current["price"] == price:
                continue
            if current is not None:
                current["end_ns"] = timestamp
                current["end_reason"] = "replaced_open"
            matching = [item for item in intents[client] if item[0] <= timestamp and item[1] == price]
            if not matching:
                continue
            intent_ns, _, queue, purpose, quantity = matching[-1]
            # Modify events omit purpose; the original client intent retains it.
            if purpose is None:
                purpose = next((item[3] for item in intents[client] if item[3] is not None), None)
            side = order.get("side")
            if side not in ("BUY", "SELL"):
                continue
            segment = {"run_id": run, "client_id": client, "purpose": purpose,
                       "side": side, "price": price, "start_ns": timestamp,
                       "end_ns": None, "end_reason": None, "own_fill": False,
                       "own_order_quantity_units": quantity,
                       **context(prior(decisions, decision_times, intent_ns),
                                 prior(features, feature_times, intent_ns), side, price, queue)}
            segments.append(segment)
            active[client] = segment
        elif state in ("FILLED", "CANCELED", "CANCELLED", "REJECTED"):
            current = active.get(client)
            if current is not None and current["price"] == price:
                current["end_ns"] = timestamp
                current["end_reason"] = state
                del active[client]
    end = acceptance["live_report"]["ended_at_epoch_ns"]
    for segment in active.values():
        segment["end_ns"] = end
        segment["end_reason"] = "run_end_censored"
    fills = new_fills(acceptance)
    unmatched = []
    for fill in fills:
        client = fill.get("order_ref")
        when = int(fill["timestamp_micros"]) * 1000
        price = number(fill.get("price"))
        candidates = [segment for segment in segments if segment["client_id"] == client
                      and segment["price"] == price and segment["start_ns"] - 1_000_000_000 <= when
                      <= segment["end_ns"] + 1_000_000_000]
        if candidates:
            segment = min(candidates, key=lambda item: abs(when - max(item["start_ns"], min(when, item["end_ns"]))))
            segment["own_fill"] = True
            segment["first_fill_ns"] = min(when, segment.get("first_fill_ns", when))
            segment["own_first_fill_units"] = number(fill.get("quantity"))
        elif str(client).startswith("arcus-mm-"):
            unmatched.append(str(fill.get("trade_id")))
    for segment in segments:
        end = min(segment["end_ns"], segment.get("first_fill_ns", segment["end_ns"]))
        segment["exposure_s"] = max(0, end - segment["start_ns"]) / 1e9
        if segment["own_fill"]:
            opposite = "SELL" if segment["side"] == "BUY" else "BUY"
            traded = sum(number(trade.get("quantity")) or 0 for trade in public_trades.values()
                         if trade.get("side") == opposite and number(trade.get("price")) == segment["price"]
                         and segment["start_ns"] - 250_000_000 <=
                         int(trade.get("source_timestamp") or 0) * 1000 <= segment["first_fill_ns"] + 100_000_000)
            segment["public_at_quote_before_fill_units"] = traded
            queue_units = segment["queue_ahead_usd"] / segment["price"] if segment["queue_ahead_usd"] is not None else None
            segment["trade_only_queue_clearance_explains_fill"] = (traded >= queue_units + segment["own_first_fill_units"] - 1e-8
                                                                   if queue_units is not None else None)
        exact = [visible for timestamp, price, visible in quote_level_changes[segment["client_id"]]
                 if segment["start_ns"] <= timestamp <= end and price == segment["price"] and visible is not None]
        sampled = []
        if not exact:
            side_key = "bids" if segment["side"] == "BUY" else "asks"
            for decision in decisions:
                if not segment["start_ns"] <= decision["at_epoch_ns"] <= end:
                    continue
                level = next((number(row.get("quantity")) for row in (decision.get("book") or {}).get(side_key, [])
                              if number(row.get("price")) == segment["price"]), None)
                if level is not None:
                    sampled.append(level)
        observed = exact if exact else sampled
        segment["queue_observation_source"] = "l2_changes" if exact else "sampled_book_1s" if sampled else "none"
        segment["observed_quote_level_changes"] = len(exact)
        segment["sampled_quote_level_observations"] = len(sampled)
        segment["min_visible_at_quote_price_units"] = min(observed) if observed else None
        segment["last_visible_at_quote_price_units"] = observed[-1] if observed else None
        queue_units = (segment["queue_ahead_usd"] / segment["price"]
                       if segment["queue_ahead_usd"] is not None else None)
        baseline = ((queue_units or 0) + (segment["own_order_quantity_units"] or 0)
                    if queue_units is not None and segment["own_order_quantity_units"] is not None else None)
        prior_visible = baseline
        gross_decrease = 0.0
        gross_increase = 0.0
        for visible in observed:
            if prior_visible is not None:
                gross_decrease += max(0, prior_visible - visible)
                gross_increase += max(0, visible - prior_visible)
            prior_visible = visible
        segment["visible_gross_decrease_units"] = gross_decrease if observed and baseline is not None else None
        segment["visible_gross_increase_units"] = gross_increase if observed and baseline is not None else None
        segment["optimistic_queue_ahead_remaining_units"] = (max(0, queue_units - gross_decrease)
                                                              if observed and queue_units is not None and baseline is not None else None)
    return segments, fills, unmatched


def bins(segment):
    distance = segment["distance_from_best_bps"]
    queue = segment["queue_ahead_usd"]
    spread = segment["spread_bps"]
    sigma = segment["volatility_1s_bps"]
    flow = segment["pre_open_flow_markout_bps"]
    remaining = segment["optimistic_queue_ahead_remaining_units"]
    return {"side": segment["side"],
            "distance": "unknown" if distance is None else "inside" if distance < -0.05 else "best" if distance <= 0.15 else "0.15-1bp" if distance <= 1 else "1-3bp" if distance <= 3 else ">3bp",
            "queue_usd": "unknown" if queue is None else "no_visible_queue_off_best" if queue < 0.01 and distance is not None and distance > 0.15 else "zero_at_best_or_inside" if queue < 0.01 else "<=$25" if queue <= 25 else ">$25",
            "spread": "unknown" if spread is None else "<=1bp" if spread <= 1 else ">1bp",
            "volatility": "unknown" if sigma is None else "<=0.6bp/sqrt(s)" if sigma <= 0.6 else ">0.6bp/sqrt(s)",
            "flow": "unknown" if flow is None else "negative" if flow < 0 else "nonnegative",
            "visible_queue_drain": "unobserved" if remaining is None else "could_clear_initial_queue" if remaining <= 1e-8 else "initial_queue_not_visibly_cleared"}


def summarize(segments, cycle_links, purpose):
    selected = [s for s in segments if s["purpose"] == purpose and s["exposure_s"] > 0]
    groups = defaultdict(list)
    for segment in selected:
        labels = bins(segment)
        for dimension, label in labels.items():
            groups[(dimension, label)].append(segment)
        for dimensions in (("side", "distance"), ("side", "queue_usd"),
                           ("side", "volatility"), ("side", "volatility", "flow"),
                           ("side", "volatility", "queue_usd"),
                           ("side", "distance", "queue_usd")):
            groups[("_".join(dimensions), "|".join(labels[name] for name in dimensions))].append(segment)
    result = []
    for (dimension, label), items in sorted(groups.items()):
        seconds = sum(item["exposure_s"] for item in items)
        fills = sum(item["own_fill"] for item in items)
        cycles = ([cycle_links[(item["run_id"], item["client_id"])] for item in items
                   if item["own_fill"] and (item["run_id"], item["client_id"]) in cycle_links]
                  if purpose == "BoundedPassiveProbe" else [])
        passive = sum(cycle["exit_type"] == "passive" for cycle in cycles)
        net = sum(Decimal(cycle["net_usd"]) for cycle in cycles)
        notional = sum(Decimal(cycle["entry_notional_usd"]) for cycle in cycles)
        returns = [float(cycle["net_bps_on_entry_notional"]) for cycle in cycles]
        result.append({"dimension": dimension, "label": label, "segments": len(items),
                       "exposure_seconds": round(seconds, 3), "filled_segments": fills,
                       "descriptive_fills_per_hour": round(fills * 3600 / seconds, 2) if seconds else None,
                       "linked_cycles": len(cycles) if purpose == "BoundedPassiveProbe" else None,
                       "passive_exit_cycles": passive if purpose == "BoundedPassiveProbe" else None,
                       "ioc_exit_cycles": len(cycles) - passive if purpose == "BoundedPassiveProbe" else None,
                       "cycle_net_bps": round(float(net / notional * 10000), 3) if notional else None,
                       "cycle_worst_bps": round(min(returns), 3) if returns else None,
                       "positive_cycles": sum(value > 0 for value in returns),
                       "cycle_net_usd": round(float(net), 8),
                       "net_usd_per_hour_quote_exposure": round(float(net) * 3600 / seconds, 5) if seconds else None})
    return selected, result


def analyze(audit_dir, acceptance_dir):
    audits = {}
    for path in audit_dir.glob("*hype*controlled_events.jsonl"):
        with path.open(encoding="utf-8") as handle:
            start = json.loads(handle.readline())
        if start.get("kind") == "START":
            audits[start["run_id"]] = path
    segments = []
    cycle_links = {}
    used = []
    unmatched = []
    account_pnl = Decimal(0)
    completed_cycles = 0
    for path in sorted(acceptance_dir.glob("*hype*acceptance*.json")):
        acceptance = json.loads(path.read_text(encoding="utf-8-sig"))
        run = (acceptance.get("live_report") or {}).get("run_id")
        if (run not in audits or acceptance.get("status") not in ("COMPLETE_LIFECYCLE_FLAT", "NO_FILL_OBSERVED_FLAT")
                or acceptance["live_report"].get("reason") not in ("duration_complete", "shutdown_signal")):
            continue
        current, fills, missed = segments_for(audits[run], acceptance)
        segments.extend(current)
        unmatched.extend((run, trade) for trade in missed)
        cycles = cycles_for(acceptance)
        observed_pnl = sum((Decimal(cycle["net_usd"]) for cycle in cycles), Decimal(0))
        authoritative_pnl = Decimal(str(acceptance["net_cash_pnl_change_usd"]))
        if observed_pnl != authoritative_pnl:
            raise ValueError(f"{path}: fill cycles {observed_pnl} differ from account {authoritative_pnl}")
        account_pnl += authoritative_pnl
        completed_cycles += len(cycles)
        for cycle in cycles:
            first = next((fill for fill in fills if fill["timestamp_micros"] == cycle["entry_timestamp_micros"]), None)
            if first is not None:
                cycle_links[(run, first["order_ref"])] = cycle
        used.append({"run_id": run, "audit": str(audits[run]), "acceptance": str(path)})
    if unmatched or len(cycle_links) != completed_cycles:
        raise ValueError(f"own fills or first entries failed to link: {unmatched}, {len(cycle_links)}/{completed_cycles}")
    entry, groups = summarize(segments, cycle_links, "BoundedPassiveProbe")
    exit_quotes, exit_groups = summarize(segments, cycle_links, "PassiveInventoryExit")
    trade_only_unexplained = [segment for segment in entry if segment["own_fill"]
                             and segment["trade_only_queue_clearance_explains_fill"] is False]
    first_entry_cycles = [{"run_id": segment["run_id"], "client_id": segment["client_id"],
                           "entry_timestamp_micros": cycle_links[(segment["run_id"], segment["client_id"])]["entry_timestamp_micros"],
                           "labels": bins(segment),
                           "features": {key: segment[key] for key in ("distance_from_best_bps", "queue_ahead_usd", "spread_bps", "volatility_1s_bps", "pre_open_flow_markout_bps")},
                           "queue_lifecycle": {key: segment.get(key) for key in ("queue_observation_source", "observed_quote_level_changes", "sampled_quote_level_observations", "min_visible_at_quote_price_units", "last_visible_at_quote_price_units", "visible_gross_decrease_units", "visible_gross_increase_units", "optimistic_queue_ahead_remaining_units", "public_at_quote_before_fill_units", "trade_only_queue_clearance_explains_fill")},
                           "exit_type": cycle_links[(segment["run_id"], segment["client_id"])]["exit_type"],
                           "net_bps": cycle_links[(segment["run_id"], segment["client_id"])]["net_bps_on_entry_notional"]}
                          for segment in entry if segment["own_fill"]
                          and (segment["run_id"], segment["client_id"]) in cycle_links]
    first_entry_cycles.sort(key=lambda row: row["entry_timestamp_micros"])
    return {"schema": "arcus-own-quote-conditional-economics-v1", "runs": used,
            "completed_account_cycles": completed_cycles,
            "linked_first_entry_cycles": len(cycle_links),
            "account_net_pnl_usd": str(account_pnl),
            "entry_segments": len(entry), "entry_filled_segments": sum(s["own_fill"] for s in entry),
            "passive_exit_segments": len(exit_quotes),
            "passive_exit_filled_segments": sum(s["own_fill"] for s in exit_quotes),
            "entry_segments_with_quote_level_changes": sum(s["observed_quote_level_changes"] > 0 for s in entry),
            "entry_segments_with_sampled_book_observations": sum(s["sampled_quote_level_observations"] > 0 for s in entry),
            "passive_exit_segments_with_quote_level_changes": sum(s["observed_quote_level_changes"] > 0 for s in exit_quotes),
            "passive_exit_segments_with_sampled_book_observations": sum(s["sampled_quote_level_observations"] > 0 for s in exit_quotes),
            "passive_exit_exposure_seconds": round(sum(s["exposure_s"] for s in exit_quotes), 3),
            "filled_segments_with_quote_level_changes": sum(s["own_fill"] and s["observed_quote_level_changes"] > 0 for s in entry),
            "filled_segments_not_explained_by_static_queue_plus_public_trades": len(trade_only_unexplained),
            "entry_exposure_seconds": round(sum(s["exposure_s"] for s in entry), 3),
            "unmatched_own_fill_trade_ids": unmatched,
            "groups": groups, "passive_exit_groups": exit_groups,
            "first_entry_cycles": first_entry_cycles,
            "limitations": "Conditioned on orders actually submitted by changing policies; cancel/reprice censor exposure and create selection bias. Features use the latest logged decision at or before the submit/modify ACK, which may lag the actual send by milliseconds; no post-OPEN feature is used. OPEN-to-fill time uses exchange fill timestamp and local OPEN receive time; <=1s matching tolerance handles channel lag. Queue ahead is the submit/modify estimate and may be stale at OPEN. Exact L2 level changes take precedence; older runs fall back to roughly one-second book samples that miss intervening changes and omit levels outside the recorded depth. Gross visible decreases give only an optimistic bound: canceled volume may have been behind us, increases may join behind us, our own quantity and cross-channel timing may distort the baseline. This cannot identify actual exchange rank. Public trade volume below static queue plus own fill is consistent with cancellations, stale depth, different matching priority, or clock/stream effects. Groups are sparse descriptive cohorts, not forward probabilities or profit permissions. A cycle is linked to its first entry order; later additions are not independent cycles. Public flow is an observed pre-open feature, not own-fill alpha."}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--audit-dir", type=Path, required=True)
    parser.add_argument("--acceptance-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    rendered = json.dumps(analyze(args.audit_dir, args.acceptance_dir), ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
