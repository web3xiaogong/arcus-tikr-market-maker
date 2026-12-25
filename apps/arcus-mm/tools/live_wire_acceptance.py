#!/usr/bin/env python3
"""Exercise the production Arcus CLI against synthetic loopback REST and WS servers.

This is an integration acceptance probe, not a simulator or profitability test.
It refuses non-loopback endpoints and labels all generated account/order events
as SYNTHETIC_LOCAL_WIRE_NOT_MAINNET.
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import secrets
import shutil
import signal
import sys
import tempfile
import time
from decimal import Decimal
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlsplit

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey, Ed25519PublicKey
from websockets.asyncio.server import ServerConnection, serve


ADDRESS = "0xabcdefabcdefabcdefabcdefabcdefabcdefabcd"
MARKET = "BTC-USD"
MARKET_ID = 1
TICK = Decimal("0.1")
STEP = Decimal("0.0001")
INITIAL_BID = Decimal("83949.9")
INITIAL_ASK = Decimal("83950.0")


def decimal_units(value: Any, unit: Decimal) -> int:
    amount = Decimal(str(value)) / unit
    if amount != amount.to_integral_value():
        raise ValueError(f"wire value {value!r} is not an exact unit multiple")
    return int(amount)


def canonical(value: dict[str, Any]) -> bytes:
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def verify_rpc_signature(method: str, payload: dict[str, Any], timestamp: str,
                         signature: str, public_key_hex: str) -> None:
    """Verify the same typed canonical payload the production signer submits."""
    ts = int(timestamp)
    address = str(payload.get("address", ADDRESS)).lower()
    account_index = int(payload.get("accountIndex", 0))
    market_id = int(payload.get("marketId", MARKET_ID))
    if method == "placeOrder":
        side = payload.get("orderSide", payload.get("side"))
        body = {
            "ad": address, "ai": account_index, "c": payload.get("clientId"),
            "ct": ts, "g": int(payload["goodTilTime"]) * 1000,
            "m": market_id, "op": 1,
            "p": decimal_units(payload["price"], TICK),
            "q": decimal_units(payload["quantity"], STEP),
            "r": int(bool(payload.get("reduceOnly", False))),
            "s": 0 if side == "BUY" else 1,
            "t": {"GTT": 0, "FOK": 1, "IOC": 2, "ALO": 3}[payload["timeInForce"]],
            "v": 1,
        }
        if body["c"] is None:
            del body["c"]
        data = canonical(body)
    elif method == "modifyOrder":
        body = {
            "ad": address, "ai": account_index, "c": payload.get("clientId"),
            "ct": ts, "g": int(payload["goodTilTime"]) * 1000,
            "id": payload.get("orderId"), "m": market_id, "op": 3,
            "p": decimal_units(payload["price"], TICK),
            "q": decimal_units(payload["quantity"], STEP),
            "r": int(bool(payload.get("reduceOnly", False))),
            "s": 0 if payload.get("side", payload.get("orderSide")) == "BUY" else 1,
            "t": {"GTT": 0, "FOK": 1, "IOC": 2, "ALO": 3}[payload["timeInForce"]],
            "v": 1,
        }
        body = {key: value for key, value in body.items() if value is not None}
        data = canonical(body)
    elif method == "cancelOrder":
        client_id = payload.get("clientId")
        order_id = payload.get("orderId")
        body = {"ad": address, "ai": account_index}
        if client_id is not None:
            body["c"] = client_id
        body["ct"] = ts
        if order_id is not None:
            body["id"] = order_id
        body["m"] = market_id
        body["op"] = 2
        body["v"] = 1
        data = canonical(body)
    elif method == "scheduleCancel":
        data = str(ts).encode() + b"scheduleCancel" + canonical(payload)
    else:
        # Future control methods still must be signed with the fixture key.
        raise ValueError(f"unexpected signed WS method {method}")
    Ed25519PublicKey.from_public_bytes(bytes.fromhex(public_key_hex)).verify(
        bytes.fromhex(signature), data
    )


class Fixture:
    def __init__(self, api_key: str):
        self.api_key = api_key
        self.rest_base = ""
        self.ws_url = ""
        self.socket: ServerConnection | None = None
        self.send_lock = asyncio.Lock()
        self.subscriptions: set[str] = set()
        self.rest_counts: dict[str, int] = {}
        self.rest_log: list[dict[str, Any]] = []
        self.rpc_log: list[dict[str, Any]] = []
        self.rpc_methods: list[str] = []
        self.rpc_signature_checks: list[bool] = []
        self.open_order: dict[str, Any] | None = None
        self.open_orders: dict[str, dict[str, Any]] = {}
        self.order_statuses: dict[str, str] = {}
        self.fill_rows: list[dict[str, Any]] = []
        self.position = Decimal("0")
        self.entry_price = Decimal("0")
        self.order_id = "wire-order-1"
        self.client_id = ""
        self.order_side = ""
        self.order_status = "OPEN"
        self.cancelled = False
        self.book_bid_prices = ["83949.9", "83949.8", "83949.7"]
        self.book_ask_prices = ["83950.0", "83950.1", "83950.2"]
        self.book_sequence = 100
        self.place_seen = asyncio.Event()
        self.fill_reconciled = asyncio.Event()
        self.modify_seen = asyncio.Event()
        self.cancel_seen = asyncio.Event()
        self.cancel_reconciled = asyncio.Event()
        self.market_ack_seen = asyncio.Event()
        self.dms_seen = asyncio.Event()
        self.dms_cleared = asyncio.Event()
        self.errors: list[str] = []

    async def send(self, value: dict[str, Any]) -> None:
        if self.socket is None:
            raise RuntimeError("CLI has no local WS connection")
        async with self.send_lock:
            await self.socket.send(json.dumps(value, separators=(",", ":")))

    def rest_response(self, path: str, query: dict[str, list[str]]) -> tuple[int, dict[str, Any]]:
        self.rest_counts[path] = self.rest_counts.get(path, 0) + 1
        if path == "/v1/markets":
            return 200, {"markets": [{
                "marketDisplayName": MARKET, "marketId": MARKET_ID, "status": "ONLINE",
                "baseAsset": "BTC", "quoteAsset": "USD", "tickSize": str(TICK),
                "stepSize": str(STEP), "minOrderNotional": "5",
                "minOrderSize": str(STEP), "tickTiers": [],
            }]}
        if path == "/v1/apiKeys":
            return 200, {"apiKeys": [{"apiKey": self.api_key, "address": ADDRESS,
                                      "accountIndex": 0, "allSubaccounts": False,
                                      "status": "ACTIVE", "validUntil": 0}]}
        if path == "/v1/time":
            return 200, {"timeNs": str(time.time_ns())}
        if path == "/v1/account/stats":
            return 200, {"tradingFeeTier": {"level": 0, "makerFeePpm": 0,
                                             "takerFeePpm": 225}}
        if path == "/v1/account":
            return 200, {"account": {"accountIndex": 0, "address": ADDRESS,
                                      "equity": "10000", "netDeposits": "10000",
                                      "freeCollateral": "9000"}}
        if path == "/v1/positions":
            if self.position == 0:
                body = {"positions": {}}
            else:
                mark = Decimal(str(self.open_order.get("mark", INITIAL_ASK) if self.open_order else INITIAL_ASK))
                body = {"positions": {str(MARKET_ID): {
                    "marketId": MARKET_ID, "size": str(self.position),
                    "averageEntryPrice": str(self.entry_price),
                    "markPrice": str(mark), "notional": str(abs(self.position) * mark),
                    "sequenceNumber": self.rest_counts[path],
                }}}
            if self.fill_rows:
                self.fill_reconciled.set()
            return 200, body
        if path == "/v1/openOrders":
            rows = [dict(order) for order in self.open_orders.values()]
            if self.cancel_seen.is_set() and not rows:
                self.cancel_reconciled.set()
            return 200, {"orders": rows}
        if path == "/v1/fills":
            return 200, {"fills": list(self.fill_rows)}
        if path.startswith("/v1/order/"):
            order_id = path.rsplit("/", 1)[-1]
            return 200, {"order": {"orderId": order_id,
                                    "status": self.order_statuses.get(order_id, "UNKNOWN")}}
        if path in ("/v1/fundingPayments", "/v1/account/fundingPayments"):
            return 200, {"payments": []}
        return 404, {"error": "fixture has no route", "path": path}

    async def rest_handler(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                line = await reader.readline()
                if not line:
                    break
                try:
                    method, target, _version = line.decode("ascii").strip().split(" ", 2)
                    headers: dict[str, str] = {}
                    while True:
                        line = await reader.readline()
                        if line in (b"\r\n", b"\n", b""):
                            break
                        name, value = line.decode("latin-1").split(":", 1)
                        headers[name.strip().lower()] = value.strip()
                    length = int(headers.get("content-length", "0"))
                    if length:
                        await reader.readexactly(length)
                    url = urlsplit(target)
                    query = parse_qs(url.query)
                    status, body = self.rest_response(url.path, query)
                    self.rest_log.append({"method": method, "path": url.path, "query": query,
                                          "status": status})
                    encoded = json.dumps(body, separators=(",", ":"), default=str).encode()
                    phrase = "OK" if status == 200 else "Not Found"
                    writer.write((f"HTTP/1.1 {status} {phrase}\r\n"
                                  "Content-Type: application/json\r\n"
                                  f"Content-Length: {len(encoded)}\r\n"
                                  "Connection: keep-alive\r\n\r\n").encode("ascii") + encoded)
                    await writer.drain()
                except (ValueError, UnicodeError, asyncio.IncompleteReadError) as exc:
                    self.errors.append(f"REST parse/route error: {exc}")
                    break
        except (ConnectionError, asyncio.CancelledError):
            pass
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except ConnectionError:
                pass

    async def ws_handler(self, websocket: ServerConnection) -> None:
        self.socket = websocket
        try:
            async for raw in websocket:
                try:
                    frame = json.loads(raw)
                    if frame.get("type") == "subscribe":
                        channel = frame.get("channel", "")
                        self.subscriptions.add(channel)
                        market_channel = channel in ("l2OrderbookUpdates", "trades")
                        ack: dict[str, Any] = {"type": "subscribed", "channel": channel,
                                               "id": frame.get("id")}
                        if market_channel:
                            ack["contents"] = self.initial_contents(channel)
                        else:
                            ack["id"] = ADDRESS
                            ack["accountIndex"] = 0
                            ack["market"] = MARKET
                            ack["contents"] = self.initial_contents(channel)
                        await self.send(ack)
                        if channel == "l2OrderbookUpdates":
                            self.market_ack_seen.set()
                        if self.subscriptions.issuperset({"positions", "orders", "userFills",
                                                           "l2OrderbookUpdates", "trades"}):
                            await self.seed_market_stream()
                    elif frame.get("type") == "post":
                        await self.handle_post(frame)
                    else:
                        self.errors.append(f"unexpected WS frame type {frame.get('type')!r}")
                except Exception as exc:  # report the exact local fixture failure
                    self.errors.append(f"WS fixture handling error: {type(exc).__name__}: {exc}")
                    raise
        except Exception as exc:
            self.errors.append(f"WS connection ended: {type(exc).__name__}: {exc}")
        finally:
            if self.socket is websocket:
                self.socket = None

    @staticmethod
    def initial_contents(channel: str) -> dict[str, Any] | list[Any]:
        if channel == "l2OrderbookUpdates":
            return {"lastSequenceId": 100,
                    "bids": [["83949.9", "0.8"], ["83949.8", "0.6"], ["83949.7", "0.5"]],
                    "asks": [["83950.0", "0.8"], ["83950.1", "0.6"], ["83950.2", "0.5"]]}
        if channel == "positions":
            return {"isSnapshot": True, "lastSequenceId": 100, "positions": {}}
        if channel in ("orders", "userFills"):
            return []
        return {}

    async def seed_market_stream(self) -> None:
        # Two causal trade→book pairs provide only the features needed to permit
        # a labeled bounded probe; they do not claim queue fill odds or alpha.
        await self.send({"type": "channel_data", "channel": "trades", "id": MARKET,
                         "contents": [{"tradeId": "public-sell-1", "side": "SELL",
                                       "price": str(INITIAL_BID), "size": "0.001"}]})
        await self.send(self.book_delta(101, "83950.9", "83951.0"))
        await self.send({"type": "channel_data", "channel": "trades", "id": MARKET,
                         "contents": [{"tradeId": "public-buy-1", "side": "BUY",
                                       "price": "83951.0", "size": "0.001"}]})
        await self.send(self.book_delta(102, "83951.9", "83952.0"))
        # Account events are reconciled on a five-second cadence. Keep the
        # market stream alive past that cadence so a fresh, causal book update
        # can drive a quote after the account snapshot becomes current.
        asyncio.create_task(self.delayed_market_updates())

    async def delayed_market_updates(self) -> None:
        await asyncio.sleep(5.2)
        for _ in range(20):
            if self.socket is None or self.place_seen.is_set():
                return
            await self.send(self.book_delta(self.book_sequence + 1, "83952.9", "83953.0"))
            await asyncio.sleep(0.4)

    def book_delta(self, sequence: int, bid: str, ask: str) -> dict[str, Any]:
        self.book_sequence = sequence
        bids = [[price, "0"] for price in self.book_bid_prices]
        asks = [[price, "0"] for price in self.book_ask_prices]
        bid_levels = [bid, str(Decimal(bid) - Decimal("0.1")),
                      str(Decimal(bid) - Decimal("0.2"))]
        ask_levels = [ask, str(Decimal(ask) + Decimal("0.1")),
                      str(Decimal(ask) + Decimal("0.2"))]
        bids.extend([[price, size] for price, size in zip(bid_levels, ("0.8", "0.6", "0.5"))])
        asks.extend([[price, size] for price, size in zip(ask_levels, ("0.8", "0.6", "0.5"))])
        self.book_bid_prices = bid_levels
        self.book_ask_prices = ask_levels
        return {"type": "channel_data", "channel": "l2OrderbookUpdates", "id": MARKET,
                "contents": {"lastSequenceId": sequence,
                             "bids": bids, "asks": asks}}

    async def handle_post(self, frame: dict[str, Any]) -> None:
        request = frame.get("request") or {}
        method = str(request.get("type", ""))
        payload = request.get("payload") or {}
        api_key = str(request.get("apiKey", ""))
        timestamp = str(request.get("timestamp", ""))
        signature = str(request.get("signature", ""))
        if api_key != self.api_key:
            raise ValueError("WS RPC apiKey does not match synthetic registered fixture key")
        verify_rpc_signature(method, payload, timestamp, signature, self.api_key)
        self.rpc_signature_checks.append(True)
        self.rpc_methods.append(method)
        result: dict[str, Any] = {"orderId": self.order_id, "status": "ACK"}
        if method == "scheduleCancel":
            if "time" in payload:
                result["status"] = "ARMED"
                self.dms_seen.set()
            else:
                result["status"] = "CLEARED"
                self.dms_cleared.set()
        elif method == "placeOrder":
            if payload.get("timeInForce") != "ALO" or payload.get("reduceOnly") is not False:
                raise ValueError("entry quote was not a passive ALO non-reduce-only order")
            client_id = str(payload.get("clientId", ""))
            side = str(payload.get("orderSide", payload.get("side", "")))
            quantity = Decimal(str(payload["quantity"]))
            order_id = f"wire-order-{len(self.order_statuses) + 1}"
            order = {
                "orderId": order_id, "clientId": client_id, "marketId": MARKET_ID,
                "side": side, "remainingSize": str(quantity),
                "quantity": str(quantity), "price": str(payload["price"]),
                "status": "OPEN", "mark": INITIAL_ASK,
            }
            self.open_orders[client_id] = order
            self.order_statuses[order_id] = "OPEN"
            if self.open_order is None:
                self.client_id, self.order_side, self.order_id = client_id, side, order_id
                self.open_order = order
                self.place_seen.set()
            result.update({"clientId": client_id, "orderId": order_id, "status": "OPEN"})
        elif method == "modifyOrder":
            client_id = str(payload.get("clientId", ""))
            order = self.open_orders.get(client_id)
            if order is None:
                raise ValueError("modify did not target the fixture's owned order")
            order.update({"price": str(payload["price"]),
                                    "quantity": str(payload["quantity"]),
                                    "remainingSize": str(max(Decimal("0"),
                                        Decimal(str(payload["quantity"])) -
                                        sum(Decimal(row["size"]) for row in self.fill_rows
                                            if row["clientId"] == client_id))),
                                    "mark": Decimal(str(payload["price"]))})
            if client_id == self.client_id:
                self.modify_seen.set()
            result.update({"clientId": client_id, "orderId": order["orderId"], "status": "OPEN"})
        elif method in ("cancelOrder", "cancelAllOrders"):
            client_id = str(payload.get("clientId", ""))
            order = self.open_orders.pop(client_id, None)
            if order is None:
                order = next((row for row in self.open_orders.values()
                              if row["orderId"] == payload.get("orderId")), None)
                if order is not None:
                    self.open_orders.pop(order["clientId"], None)
            if order is not None:
                self.order_statuses[order["orderId"]] = "CANCELED"
                result["orderId"] = order["orderId"]
            self.cancel_seen.set()
            result.update({"clientId": client_id or None, "status": "CANCEL_ACKNOWLEDGED"})
        else:
            raise ValueError(f"unexpected signed RPC method {method}")
        self.rpc_log.append({"method": method, "status": 202,
                             "clientId": payload.get("clientId"),
                             "schedule_time_present": "time" in payload if method == "scheduleCancel" else None,
                             "timeInForce": payload.get("timeInForce"),
                             "reduceOnly": payload.get("reduceOnly")})
        await self.send({"type": "response", "id": frame.get("id"), "status": 202,
                         "result": result})

    async def inject_partial_fill_and_reprice(self) -> dict[str, Any]:
        await asyncio.wait_for(self.place_seen.wait(), timeout=15)
        assert self.open_order is not None
        total = Decimal(self.open_order["remainingSize"])
        fill_size = (total / Decimal(2) / STEP).to_integral_value(rounding="ROUND_FLOOR") * STEP
        if fill_size <= 0 or fill_size >= total:
            raise RuntimeError(f"probe order quantity {total} is too small to retain a partial order")
        price = Decimal(self.open_order["price"])
        side = self.order_side
        signed = fill_size if side == "BUY" else -fill_size
        self.position += signed
        self.entry_price = price
        fill = {"tradeId": "synthetic-partial-fill-1", "clientId": self.client_id,
                "orderId": self.order_id, "marketId": MARKET_ID, "side": side,
                "size": str(fill_size), "price": str(price), "feePaid": "0",
                "timestamp": time.time_ns() // 1000}
        self.fill_rows.append(fill)
        self.open_order["remainingSize"] = str(total - fill_size)
        self.open_order["mark"] = price
        await self.send({"type": "channel_data", "channel": "userFills", "id": ADDRESS,
                         "accountIndex": 0, "market": MARKET, "contents": fill})
        await asyncio.wait_for(self.fill_reconciled.wait(), timeout=12)
        # Move the book far enough to exceed the two-tick reprice hysteresis.
        bid = str(Decimal("83961.9"))
        ask = str(Decimal("83962.0"))
        # Keep fresh book events arriving through the next account reconcile.
        # The first update can race the REST position/open-order/fill reads.
        for offset in range(20):
            if self.modify_seen.is_set() or self.socket is None:
                break
            next_bid = Decimal(bid) + Decimal(offset)
            await self.send(self.book_delta(self.book_sequence + 1,
                                            str(next_bid), str(next_bid + Decimal("0.1"))))
            await asyncio.sleep(0.6)
        return {"tradeId": fill["tradeId"], "side": side, "price": str(price),
                "quantity": str(fill_size), "remainingSize": str(total - fill_size),
                "netPosition": str(self.position)}


async def run(args: argparse.Namespace) -> dict[str, Any]:
    data_parent = Path(args.data_root).expanduser().resolve()
    required_root = data_parent / "_work"
    if not data_parent.is_dir() or not required_root.is_dir():
        raise RuntimeError(f"research data root or _work is unavailable; fail-closed: {data_parent}")
    binary = args.binary.resolve()
    if not binary.is_file():
        raise RuntimeError(f"compiled arcus-mm executable not found: {binary}")
    binary_sha256 = hashlib.sha256(binary.read_bytes()).hexdigest()

    scratch = Path(tempfile.mkdtemp(prefix="arcus-mm-live-wire-", dir=required_root))
    app_root = scratch / "data-root"
    for folder in ("bronze", "normalized", "gold", "health", "_work"):
        (app_root / folder).mkdir(parents=True, exist_ok=True)
    seed = secrets.token_bytes(32)
    seed_file = scratch / "synthetic-seed.hex"
    seed_file.write_text(seed.hex(), encoding="ascii")
    try:
        private_key = Ed25519PrivateKey.from_private_bytes(seed)
        public_key = private_key.public_key().public_bytes(
            encoding=serialization.Encoding.Raw,
            format=serialization.PublicFormat.Raw,
        ).hex()
        fixture = Fixture(public_key)
        rest_server = await asyncio.start_server(fixture.rest_handler, "127.0.0.1", 0)
        rest_port = rest_server.sockets[0].getsockname()[1]
        ws_server = await serve(fixture.ws_handler, "127.0.0.1", 0,
                                max_size=2**20, ping_interval=None)
        ws_port = ws_server.sockets[0].getsockname()[1]
        fixture.rest_base = f"http://127.0.0.1:{rest_port}"
        fixture.ws_url = f"ws://127.0.0.1:{ws_port}/v1/ws"
        env = os.environ.copy()
        env.update({
            "ARCUS_MM_LIVE_AUTHORIZED": "1",
            "ARCUS_MM_ADDRESS": ADDRESS,
            "ARCUS_MM_ACCOUNT_INDEX": "0",
            "ARCUS_MM_MARKET": MARKET,
            "ARCUS_MM_REST_URL": fixture.rest_base,
            "ARCUS_MM_WS_URL": fixture.ws_url,
            "ARCUS_MM_SIGNING_SEED_FILE": str(seed_file),
            "ARCUS_MM_MAX_QUOTE_NOTIONAL_USD": "75",
            "ARCUS_MM_MAX_INVENTORY_NOTIONAL_USD": "500",
            "ARCUS_MM_MAX_DAILY_LOSS_USD": "100",
            "ARCUS_MM_PROBE_MAX_ORDER_NOTIONAL_USD": "75",
            "ARCUS_MM_QUOTE_WRITE_INTERVAL_MS": "5000",
            "ARCUS_MM_PROBE_MAX_DAILY_LOSS_USD": "5",
            "ARCUS_MM_MAX_EXIT_NOTIONAL_USD": "50",
            "ARCUS_MM_MAKER_FEE_UPPER_BPS": "1",
            "ARCUS_MM_TAKER_FEE_UPPER_BPS": "4",
            "CRYPTO_RESEARCH_DATA_ROOT": str(app_root),
        })
        # Explicit guard before any child process starts: production endpoints are
        # replaced and pinned to literal IPv4 loopback addresses.
        if "127.0.0.1" not in fixture.rest_base or "127.0.0.1" not in fixture.ws_url:
            raise RuntimeError("fixture host is not loopback")
        command = [str(binary), "live", "--duration-secs", str(args.duration_secs)]
        process = await asyncio.create_subprocess_exec(
            *command, cwd=str(args.repo_root.resolve()), env=env,
            stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT,
        )
        fill_info: dict[str, Any] | None = None
        stdout = ""
        injected = False
        phase_error: str | None = None
        try:
            fill_info = await fixture.inject_partial_fill_and_reprice()
            injected = True
            await asyncio.wait_for(fixture.modify_seen.wait(), timeout=10)
        except Exception as exc:
            phase_error = f"{type(exc).__name__}: {exc}"
        try:
            raw_stdout, _ = await asyncio.wait_for(process.communicate(),
                                                   timeout=args.duration_secs + 15)
            stdout = raw_stdout.decode("utf-8", errors="replace")
        except asyncio.TimeoutError:
            phase_error = phase_error or "production CLI did not finish after bounded duration"
            process.kill()
            raw_stdout, _ = await process.communicate()
            stdout = raw_stdout.decode("utf-8", errors="replace")
        finally:
            if process.returncode is None:
                process.terminate()
                try:
                    await asyncio.wait_for(process.wait(), timeout=3)
                except asyncio.TimeoutError:
                    process.kill()
                    await process.wait()
            ws_server.close()
            await ws_server.wait_closed()
            rest_server.close()
            await rest_server.wait_closed()

        required_rest = {"/v1/markets", "/v1/apiKeys", "/v1/time", "/v1/account",
                         "/v1/account/stats", "/v1/positions", "/v1/openOrders", "/v1/fills"}
        cli_report: dict[str, Any] = {}
        audit_events: list[dict[str, Any]] = []
        try:
            cli_report = json.loads(stdout)
            audit_path = Path(cli_report.get("audit_file", ""))
            if audit_path.is_file():
                audit_events = [json.loads(line) for line in audit_path.read_text(
                    encoding="utf-8").splitlines() if line.strip()]
        except (json.JSONDecodeError, OSError, TypeError):
            pass
        audit_summary = [
            {key: event.get(key) for key in (
                "kind", "sequence", "client_id", "purpose", "side", "price", "bid", "ask",
                "quantity", "expected_net_bps", "ev_status", "bid_block", "ask_block",
                "new_price", "reason", "phase", "bid_layers", "ask_layers", "write_interval_ready", "account_fresh", "ledger_reconciled") if key in event}
            for event in audit_events
            if event.get("kind") in ("QUOTE_DECISION", "QUOTE_PAUSED", "QUOTE_LADDER", "EXIT_WAITING_FOR_ACCOUNT_RECONCILE", "DUST_BLOCKED", "EXIT_SUBMITTED", "WORKING_QUOTE_REPRICE_CANDIDATE", "WORKING_ORDER_TERMINAL_AFTER_RECONCILE", "ORDER_WRITE_PAUSED_UNRECONCILED", "WORKING_QUOTE_RELEASED_AFTER_RECONCILE", "ALO_SUBMITTED", "ALO_MODIFY_SUBMITTED",
                                      "ALO_CANCEL_SUBMITTED", "SHUTDOWN_CANCEL_UNCONFIRMED",
                                      "SHUTDOWN_RECONCILE_FAILED")
        ]
        methods = set(fixture.rpc_methods)
        open_orders_after_cancel = fixture.cancel_reconciled.is_set()
        checks = {
            "all_rest_calls_loopback": all(row["path"].startswith("/v1/") for row in fixture.rest_log),
            "required_rest_preflight_and_reconciliation": required_rest.issubset(fixture.rest_counts),
            "all_private_and_market_subscriptions_acked": fixture.subscriptions.issuperset(
                {"positions", "orders", "userFills", "l2OrderbookUpdates", "trades"}),
            "deadman_armed_before_quote": fixture.dms_seen.is_set() and
                (not fixture.rpc_methods or fixture.rpc_methods.index("scheduleCancel") <
                 next((i for i, item in enumerate(fixture.rpc_methods) if item == "placeOrder"), 10**9)),
            "signed_alo_non_reduce_only_quote": "placeOrder" in methods and
                any(row["method"] == "placeOrder" and row["timeInForce"] == "ALO" and
                    row["reduceOnly"] is False for row in fixture.rpc_log),
            "partial_fill_reconciled_to_nonflat_position": injected and fill_info is not None and
                Decimal(fill_info["netPosition"]) != 0 and fixture.fill_reconciled.is_set(),
            "same_order_modified_after_book_move": fixture.modify_seen.is_set() and
                any(row["method"] == "modifyOrder" and row["clientId"] == fixture.client_id
                    for row in fixture.rpc_log),
            "signed_rpc_signatures_verified": len(fixture.rpc_signature_checks) == len(fixture.rpc_methods)
                and bool(fixture.rpc_signature_checks),
            "shutdown_cancel_submitted": fixture.cancel_seen.is_set(),
            "exit_reconciled_open_order_snapshot": open_orders_after_cancel,
            "deadman_disarmed_after_orders_cleared": fixture.dms_cleared.is_set() and
                cli_report.get("deadman_disarm_status") == "ACKNOWLEDGED" and
                fixture.rpc_methods[-1] == "scheduleCancel" and
                fixture.rpc_log[-1]["schedule_time_present"] is False,
            "l2_sequence_gaps_zero": cli_report.get("sequence_gaps") == 0,
            "cli_exit_code_zero": process.returncode == 0,
        }
        # If shutdown reconciliation is not yet implemented, preserve every
        # observed phase and identify that exact blocker instead of implying pass.
        status = "PASS" if all(checks.values()) else "BLOCKED_OR_FAILED"
        report = {
            "schema": "arcus-mm-live-wire-acceptance-v1",
            "status": status,
            "provenance": "SYNTHETIC_LOCAL_WIRE_NOT_MAINNET",
            "network_scope": {"rest_host": "127.0.0.1", "ws_host": "127.0.0.1",
                              "mainnet_calls": 0, "MAINNET_CALLS": 0,
                              "synthetic_private_seed": True},
            "binary": {"path": str(binary), "sha256": binary_sha256},
            "checks": checks,
            "fixture_partial_fill": fill_info,
            "rest_request_counts": fixture.rest_counts,
            "ws_subscriptions": sorted(fixture.subscriptions),
            "signed_ws_methods": fixture.rpc_log,
            "rpc_signature_verification_count": len(fixture.rpc_signature_checks),
            "cli_summary": {key: cli_report.get(key) for key in (
                "reason", "decisions", "signed_submissions", "final_net_position",
                "ledger_reconciled", "reconciliations", "status")},
            "cli_audit_summary": audit_summary,
            "cli_exit_code": process.returncode,
            "fixture_errors": [error for error in fixture.errors
                               if "no close frame received or sent" not in error],
            "phase_error": phase_error,
            "not_covered": ["429 retry behavior", "ambiguous ACK/order-history recovery",
                            "process restart recovery", "real account access or fills",
                            "profitability and queue position"],
            "evidence_note": "Synthetic account, book, fills, fees, and order responses exist only in this loopback fixture.",
        }
        if args.output:
            output = args.output.resolve()
            output.parent.mkdir(parents=True, exist_ok=True)
            output.write_text(json.dumps(report, indent=2), encoding="utf-8")
        return report
    finally:
        shutil.rmtree(scratch, ignore_errors=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    script_dir = Path(__file__).resolve().parent
    repo_root = script_dir.parents[3]
    default_binary = repo_root / "target" / "debug" / "arcus-mm.exe"
    if not default_binary.exists():
        default_binary = repo_root / "target" / "release" / "arcus-mm.exe"
    parser.add_argument("--repo-root", type=Path, default=repo_root)
    parser.add_argument("--binary", type=Path, default=default_binary)
    parser.add_argument("--duration-secs", type=int, default=12)
    parser.add_argument("--data-root", default=os.environ.get(
        "CRYPTO_RESEARCH_DATA_ROOT", r"E:\CryptoResearchDataLake"))
    parser.add_argument("--output", type=Path,
                        help="Optional path for the JSON acceptance result.")
    args = parser.parse_args()
    if not 5 <= args.duration_secs <= 120:
        parser.error("--duration-secs must be between 5 and 120")
    return args


def main() -> int:
    args = parse_args()
    try:
        report = asyncio.run(run(args))
    except Exception as exc:
        report = {
            "schema": "arcus-mm-live-wire-acceptance-v1",
            "status": "BLOCKED_OR_FAILED",
            "provenance": "SYNTHETIC_LOCAL_WIRE_NOT_MAINNET",
            "error": f"{type(exc).__name__}: {exc}",
        }
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 0 if report.get("status") == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
