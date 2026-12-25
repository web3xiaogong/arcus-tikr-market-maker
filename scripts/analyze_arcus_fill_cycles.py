#!/usr/bin/env python3
"""Attribute Arcus acceptance PnL to authoritative entry/exit fill cycles."""

from __future__ import annotations

import argparse
import json
from decimal import Decimal
from pathlib import Path


def cycles_for(acceptance: dict) -> list[dict]:
    before = {str(row["trade_id"]) for row in acceptance["preflight_before"]["recent_fills"]}
    fills = sorted((row for row in acceptance["preflight_after"]["recent_fills"]
                    if str(row.get("trade_id")) not in before),
                   key=lambda row: int(row["timestamp_micros"]))
    position = Decimal(0)
    entry_notional = Decimal(0)
    entry_quantity = Decimal(0)
    exit_notional = Decimal(0)
    exit_quantity = Decimal(0)
    cash = Decimal(0)
    fees = Decimal(0)
    entry = None
    last_exit = None
    cycles = []
    for fill in fills:
        quantity = Decimal(str(fill["quantity"]))
        price = Decimal(str(fill["price"]))
        fee = Decimal(str(fill.get("fee_paid") or 0))
        if position == 0:
            entry = fill
            entry_notional = entry_quantity = exit_notional = exit_quantity = Decimal(0)
            cash = fees = Decimal(0)
            last_exit = None
        next_position = position + (quantity if fill["side"] == "BUY" else -quantity)
        if position and next_position * position < 0:
            raise ValueError("fill crosses flat into the opposite position; split it before attribution")
        if abs(next_position) > abs(position):
            entry_notional += quantity * price
            entry_quantity += quantity
        else:
            exit_notional += quantity * price
            exit_quantity += quantity
            last_exit = fill
        cash += quantity * price * (1 if fill["side"] == "SELL" else -1) - fee
        fees += fee
        position = next_position
        if position == 0 and entry is not None:
            ref = str(fill.get("order_ref", ""))
            context = "shutdown_IOC" if ref.startswith("arcus-exit-s-") else (
                "live_IOC" if ref.startswith("arcus-exit-") else "passive")
            cycles.append({"entry_side": entry["side"], "entry_price": str(entry_notional / entry_quantity),
                           "exit_price": str(exit_notional / exit_quantity),
                           "entry_quantity": str(entry_quantity), "exit_quantity": str(exit_quantity),
                           "entry_notional_usd": str(entry_notional),
                           "exit_type": "IOC" if context != "passive" else "passive",
                           "exit_context": context, "fees_usd": str(fees), "net_usd": str(cash),
                           "net_bps_on_entry_notional": str(cash / entry_notional * 10_000),
                           "entry_timestamp_micros": entry["timestamp_micros"],
                           "exit_timestamp_micros": (last_exit or fill)["timestamp_micros"]})
            entry = None
    if position != 0:
        raise ValueError(f"new fills leave unmatched position {position}")
    return cycles


def summarize(paths: list[Path]) -> dict:
    runs = []
    all_cycles = []
    for path in paths:
        acceptance = json.loads(path.read_text(encoding="utf-8-sig"))
        cycles = cycles_for(acceptance)
        observed = sum((Decimal(row["net_usd"]) for row in cycles), Decimal(0))
        account = Decimal(str(acceptance["net_cash_pnl_change_usd"]))
        if observed != account:
            raise ValueError(f"{path}: fill cash {observed} differs from account equity change {account}")
        runs.append({"path": str(path), "status": acceptance["status"],
                     "market": acceptance["market"], "net_account_pnl_usd": str(account),
                     "cycles": cycles})
        all_cycles.extend(cycles)
    passive = [row for row in all_cycles if row["exit_type"] == "passive"]
    ioc = [row for row in all_cycles if row["exit_type"] == "IOC"]
    def weighted_bps(rows: list[dict]) -> str | None:
        notional = sum((Decimal(row["entry_notional_usd"]) for row in rows), Decimal(0))
        pnl = sum((Decimal(row["net_usd"]) for row in rows), Decimal(0))
        return str(pnl / notional * 10_000) if notional else None
    return {"schema": "arcus-authoritative-fill-cycle-attribution-v2", "runs": runs,
            "summary": {"completed_cycles": len(all_cycles), "passive_exit_cycles": len(passive),
                        "ioc_exit_cycles": len(ioc),
                        "live_ioc_exit_cycles": sum(row["exit_context"] == "live_IOC" for row in ioc),
                        "shutdown_ioc_exit_cycles": sum(row["exit_context"] == "shutdown_IOC" for row in ioc),
                        "passive_exit_net_bps": weighted_bps(passive),
                        "ioc_exit_net_bps": weighted_bps(ioc),
                        "all_cycles_net_bps": weighted_bps(all_cycles),
                        "all_cycles_net_usd": str(sum((Decimal(row["net_usd"]) for row in all_cycles), Decimal(0)))},
            "interpretation": "Authoritative realized outcomes for these fills only. Exit ratio and outcome means are not forward probabilities or proof of stable profitability."}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("acceptance", type=Path, nargs="+")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    report = summarize(args.acceptance)
    rendered = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
    if args.output:
        args.output.write_text(rendered, encoding="utf-8")
    else:
        print(rendered, end="")


if __name__ == "__main__":
    main()
