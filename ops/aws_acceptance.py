"""One-shot, account-reconciled Arcus SOL/HYPE acceptance on the AWS Docker host."""

from __future__ import annotations

import argparse
import fcntl
import json
import subprocess
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path
from urllib.parse import urlencode
from urllib.request import urlopen

COMPOSE = ["docker", "compose", "--env-file", ".env.arcus-runtime", "-f", "compose.aws-acceptance.yml"]


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def runtime_env(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        if "=" in line and not line.lstrip().startswith("#"):
            key, value = line.split("=", 1)
            values[key.strip()] = value.strip().strip('"\'')
    return values


def account_snapshot(env: dict[str, str]) -> dict[str, str]:
    query = urlencode({
        "address": env["ARCUS_MM_ADDRESS"].lower(),
        "accountIndex": env["ARCUS_MM_ACCOUNT_INDEX"],
        "market": env["ARCUS_MM_MARKET"],
    })
    with urlopen(f"https://api.arcus.xyz/v1/account?{query}", timeout=20) as response:
        payload = json.load(response)
    account = payload.get("account", payload)
    return {
        "at_utc": utc_now(),
        "equity": str(Decimal(str(account["equity"]))),
        "net_deposits": str(Decimal(str(account["netDeposits"]))),
        "free_collateral": str(Decimal(str(account["freeCollateral"]))),
        "open_position_markets": list((account.get("positions") or {}).keys()),
    }


def save(path: Path, value: object) -> None:
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def invoke(root: Path, run_dir: Path, label: str, *command: str, timeout: int = 90) -> tuple[int, dict | None]:
    args = [*COMPOSE, "run", "--rm", "--no-deps", "arcus-mm-sol", *command]
    try:
        result = subprocess.run(args, cwd=root, capture_output=True, text=True, timeout=timeout, check=False)
        code, stdout, stderr = result.returncode, result.stdout, result.stderr
    except subprocess.TimeoutExpired as exc:
        code = 124
        stdout = (exc.stdout or b"").decode("utf-8", "replace") if isinstance(exc.stdout, bytes) else (exc.stdout or "")
        stderr = (exc.stderr or b"").decode("utf-8", "replace") if isinstance(exc.stderr, bytes) else (exc.stderr or "")
        stderr += "\nHost command timeout.\n"
    (run_dir / f"{label}.stdout").write_text(stdout, encoding="utf-8")
    (run_dir / f"{label}.stderr").write_text(stderr, encoding="utf-8")
    try:
        report = json.loads(stdout)
    except json.JSONDecodeError:
        report = None
    return code, report


def stop_if_running(name: str) -> None:
    result = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True, text=True, check=False)
    if name in result.stdout.splitlines():
        subprocess.run(["docker", "stop", "-t", "45", name], capture_output=True, timeout=60, check=False)


def read_container_audit(root: Path, audit_file: str) -> list[dict]:
    if not audit_file.startswith("/data/") or ".." in Path(audit_file).parts:
        raise ValueError("invalid container audit path")
    audit_path = root / "data" / audit_file[len("/data/"):]
    result = subprocess.run(
        ["sudo", "-n", "cat", str(audit_path)],
        capture_output=True, text=True, timeout=30, check=True,
    )
    return [json.loads(line) for line in result.stdout.splitlines() if line.strip()]


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, default=Path("/home/ubuntu/arcus-mm"))
    parser.add_argument("--duration-secs", type=int, default=360)
    parser.add_argument("--preflight-only", action="store_true")
    parser.add_argument("--touch-discovery", action="store_true", help="bounded live top-of-book quote sampling with unknown EV")
    parser.add_argument("--entry-sides", choices=("BOTH", "BUY", "SELL"), default="BOTH",
                        help="new-entry sides; inventory-reducing quotes remain available")
    parser.add_argument("--passive-exit-target-bps", choices=("1", "2", "5"), default="1")
    parser.add_argument("--max-entry-volatility-1s-bps", type=Decimal,
                        help="optional forward candidate: withhold new entries above this 1s volatility; reductions stay active")
    args = parser.parse_args()
    if not 60 <= args.duration_secs <= 3600:
        parser.error("duration must be 60..3600 seconds")
    if args.max_entry_volatility_1s_bps is not None and args.max_entry_volatility_1s_bps <= 0:
        parser.error("--max-entry-volatility-1s-bps must be positive")
    root = args.root.resolve()
    env = runtime_env(root / ".env.arcus-runtime")
    market = env.get("ARCUS_MM_MARKET")
    if market not in ("SOL-USD", "HYPE-USD"):
        raise RuntimeError("runtime market must be SOL-USD or HYPE-USD")
    if not (root / "secrets" / "seed.hex").is_file():
        raise RuntimeError("mounted signing seed is missing")
    if subprocess.run(["docker", "image", "inspect", env["ARCUS_MM_IMAGE"]], capture_output=True, check=False).returncode:
        raise RuntimeError("versioned local runtime image is missing")
    available = subprocess.run(["df", "-Pk", str(root)], capture_output=True, text=True, check=True).stdout.splitlines()[1].split()[3]
    if int(available) < 524288:
        raise RuntimeError("less than 512 MiB disk available; refusing container start")

    acceptance_root = root / "acceptance"
    acceptance_root.mkdir(exist_ok=True)
    with (acceptance_root / "account-run.lock").open("w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        run_dir = acceptance_root / run_id
        run_dir.mkdir()
        summary: dict = {"schema": "arcus-mm-aws-mainnet-acceptance-v1", "run_id": run_id,
                         "market": market, "duration_secs": args.duration_secs,
                         "entry_sides": args.entry_sides,
                         "passive_exit_target_bps": args.passive_exit_target_bps,
                         "max_entry_volatility_1s_bps": str(args.max_entry_volatility_1s_bps)
                         if args.max_entry_volatility_1s_bps is not None else None,
                         "image": env["ARCUS_MM_IMAGE"],
                         "started_at_utc": utc_now(), "status": "STARTING"}

        def finish(status: str) -> int:
            summary["status"] = status
            summary["ended_at_utc"] = utc_now()
            save(run_dir / "acceptance.json", summary)
            print(json.dumps({"status": status, "run_dir": str(run_dir),
                              "net_cash_pnl_change_usd": summary.get("net_cash_pnl_change_usd")}))
            return 0 if status in ("PREFLIGHT_CLEAR", "COMPLETE_LIFECYCLE_FLAT") else 1

        reconcile_code, reconcile = invoke(root, run_dir, "reconcile", "reconcile-state")
        summary["reconcile"] = reconcile
        if reconcile_code or not reconcile or reconcile.get("status") != "AUTHORITATIVE_FLAT_RECONCILED":
            return finish("BLOCKED_RECONCILIATION")
        pre_code, before_preflight = invoke(root, run_dir, "preflight_before", "preflight")
        summary["preflight_before"] = before_preflight
        if (pre_code or not before_preflight or before_preflight.get("status") != "READ_ONLY_PREFLIGHT_CLEAR"
                or before_preflight.get("net_position") != "0"
                or before_preflight.get("open_orders_for_market") != 0
                or before_preflight.get("subaccount_non_owned_open_orders") != 0):
            return finish("BLOCKED_PREFLIGHT")
        before = account_snapshot(env)
        summary["account_before"] = before
        if before["open_position_markets"]:
            return finish("BLOCKED_OTHER_ACCOUNT_POSITIONS")
        if args.preflight_only:
            return finish("PREFLIGHT_CLEAR")

        name = f"arcus-mm-{market.split('-')[0].lower()}-accept-{run_id.lower()}"
        command = [*COMPOSE, "run", "--rm", "--no-deps",
                   "--name", name]
        if args.touch_discovery:
            command.extend(["-e", "ARCUS_MM_TOUCH_DISCOVERY=1"])
        command.extend(["-e", f"ARCUS_MM_ENTRY_SIDES={args.entry_sides}"])
        if args.max_entry_volatility_1s_bps is not None:
            command.extend(["-e", f"ARCUS_MM_MAX_ENTRY_VOLATILITY_1S_BPS={args.max_entry_volatility_1s_bps}"])
        command.extend(["-e", f"ARCUS_MM_PASSIVE_EXIT_TARGET_BPS={args.passive_exit_target_bps}"])
        command.extend(["arcus-mm-sol", "live", "--duration-secs", str(args.duration_secs)])
        with (run_dir / "live.stdout").open("w", encoding="utf-8") as output, (run_dir / "live.stderr").open("w", encoding="utf-8") as error:
            process = subprocess.Popen(command, cwd=root, stdout=output, stderr=error, text=True)
            try:
                live_exit = process.wait(timeout=args.duration_secs + 120)
            except subprocess.TimeoutExpired:
                stop_if_running(name)
                try:
                    process.wait(timeout=60)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()
                live_exit = 124
            finally:
                stop_if_running(name)
        summary["live_exit_code"] = live_exit
        try:
            summary["live_report"] = json.loads((run_dir / "live.stdout").read_text(encoding="utf-8"))
        except json.JSONDecodeError:
            summary["live_report"] = None
        counts: dict[str, int] = {}
        live_fill_ids: set[str] = set()
        live_report = summary["live_report"]
        submitted_refs: set[str] = set()
        if live_report and live_report.get("audit_file", "").startswith("/data/"):
            try:
                audit_events = read_container_audit(root, live_report["audit_file"])
            except (OSError, ValueError, subprocess.SubprocessError) as exc:
                summary["audit_read_error"] = str(exc)
                audit_events = []
            for event in audit_events:
                kind = str(event.get("kind", ""))
                counts[kind] = counts.get(kind, 0) + 1
                if kind in ("ALO_SUBMITTED", "EXIT_SUBMITTED", "SHUTDOWN_REDUCE_ONLY_IOC_SUBMITTED") and event.get("client_id"):
                    submitted_refs.add(str(event["client_id"]))
                if kind == "ACCOUNT_EVENT" and event.get("channel") == "userFills" and event.get("event_type") == "channel_data":
                    contents = event.get("contents") or {}
                    rows = contents.get("fills", [contents]) if isinstance(contents, dict) else contents
                    for fill in rows if isinstance(rows, list) else []:
                        if isinstance(fill, dict) and fill.get("tradeId"):
                            live_fill_ids.add(str(fill["tradeId"]))
        summary["lifecycle_evidence"] = {"event_counts": counts, "unique_live_fill_count": len(live_fill_ids)}
        post_code, after_preflight = invoke(root, run_dir, "preflight_after", "preflight")
        summary["preflight_after_exit_code"] = post_code
        summary["preflight_after"] = after_preflight
        before_fills = {str(fill["trade_id"]) for fill in before_preflight.get("recent_fills", []) if fill.get("trade_id")}
        new_fills = [fill for fill in (after_preflight or {}).get("recent_fills", [])
                     if fill.get("trade_id") and str(fill["trade_id"]) not in before_fills]
        linked_fills = [fill for fill in new_fills if fill.get("order_ref") in submitted_refs]
        summary["lifecycle_evidence"].update({
            "new_authoritative_fill_count": len(new_fills),
            "linked_authoritative_fill_count": len(linked_fills),
            "unlinked_authoritative_fill_count": len(new_fills) - len(linked_fills),
        })
        signed_position = Decimal("0")
        entry_fills = reduction_fills = 0
        fees_paid = Decimal("0")
        for fill in sorted(new_fills, key=lambda row: int(row.get("timestamp_micros") or 0)):
            size = Decimal(str(fill["quantity"]))
            before_position = signed_position
            signed_position += size if fill["side"] == "BUY" else -size
            if before_position == 0 and signed_position != 0:
                entry_fills += 1
            elif abs(signed_position) < abs(before_position):
                reduction_fills += 1
            if fill.get("fee_paid") is not None:
                fees_paid += Decimal(str(fill["fee_paid"]))
        summary["lifecycle_evidence"].update({
            "entry_fills_from_flat": entry_fills,
            "inventory_reducing_fills": reduction_fills,
            "new_fill_net_position_units": str(signed_position),
            "new_fill_fees_paid_usd": str(fees_paid),
        })
        try:
            after = account_snapshot(env)
            summary["account_after"] = after
            net = (Decimal(after["equity"]) - Decimal(before["equity"])
                   - Decimal(after["net_deposits"]) + Decimal(before["net_deposits"]))
            summary["net_cash_pnl_change_usd"] = str(net)
        except Exception as exc:
            summary["account_after_error"] = str(exc)
        flat = (not post_code and after_preflight and after_preflight.get("net_position") == "0"
                and after_preflight.get("open_orders_for_market") == 0
                and after_preflight.get("subaccount_non_owned_open_orders") == 0
                and summary.get("account_after", {}).get("open_position_markets") == [])
        complete = (live_exit == 0 and live_report
                    and live_report.get("status") == "STOPPED_ORDERS_CLEARED_FLAT"
                    and live_report.get("reason") in ("duration_complete", "shutdown_signal")
                    and live_report.get("deadman_disarm_status") == "ACKNOWLEDGED"
                    and flat and "net_cash_pnl_change_usd" in summary)
        if (complete and counts.get("ALO_SUBMITTED", 0) and entry_fills > 0
                and reduction_fills > 0 and len(linked_fills) == len(new_fills)
                and signed_position == 0):
            return finish("COMPLETE_LIFECYCLE_FLAT")
        if complete and not new_fills:
            return finish("NO_FILL_OBSERVED_FLAT")
        if complete:
            return finish("FILLS_OBSERVED_LIFECYCLE_INCOMPLETE_FLAT")
        if live_report and live_report.get("status") == "BLOCKED_DEADMAN_DAILY_QUOTA":
            return finish("BLOCKED_DEADMAN_DAILY_QUOTA")
        return finish("REVIEW_REQUIRED")


if __name__ == "__main__":
    try:
        sys.exit(main())
    except Exception as exc:
        print(f"AWS acceptance setup failed: {exc}", file=sys.stderr)
        sys.exit(1)
