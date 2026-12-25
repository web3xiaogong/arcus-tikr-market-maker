#!/usr/bin/env python3
"""Bounded, read-only HYPE BBO capture across Arcus, Binance USD-M and Hyperliquid.

All causal comparisons must use received_at_epoch_ns. Venue source clocks and
cross-venue price basis are recorded as diagnostics, not assumed identical.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import time
from collections import Counter
from pathlib import Path

import websockets


STREAMS = {
    "arcus": ("wss://api.arcus.xyz/v1/ws",
              {"type": "subscribe", "channel": "bbo", "id": "HYPE-USD"}),
    "binance_usdm": ("wss://fstream.binance.com/ws/hypeusdt@bookTicker", None),
    "hyperliquid": ("wss://api.hyperliquid.xyz/ws",
                    {"method": "subscribe", "subscription": {"type": "bbo", "coin": "HYPE"}}),
}


def normalize(venue: str, data: dict, received_ns: int) -> dict | None:
    bid = ask = bid_size = ask_size = source_ns = None
    if venue == "arcus" and data.get("channel") == "bbo":
        contents = data.get("contents") or {}
        bid, ask = contents.get("bestBid"), contents.get("bestAsk")
        if contents.get("timestamp") is not None:
            source_ns = int(contents["timestamp"]) * 1000
        bid, bid_size = (bid or {}).get("price"), (bid or {}).get("size")
        ask, ask_size = (ask or {}).get("price"), (ask or {}).get("size")
    elif venue == "binance_usdm" and data.get("e") == "bookTicker" and data.get("s") == "HYPEUSDT":
        bid, ask = data.get("b"), data.get("a")
        bid_size, ask_size = data.get("B"), data.get("A")
        if data.get("T") is not None:
            source_ns = int(data["T"]) * 1_000_000
    elif venue == "hyperliquid" and data.get("channel") == "bbo":
        contents = data.get("data") or {}
        if contents.get("coin") != "HYPE":
            return None
        levels = contents.get("bbo") or []
        if len(levels) == 2:
            bid, ask = levels
            bid, bid_size = (bid or {}).get("px"), (bid or {}).get("sz")
            ask, ask_size = (ask or {}).get("px"), (ask or {}).get("sz")
        if contents.get("time") is not None:
            source_ns = int(contents["time"]) * 1_000_000
    if not bid or not ask:
        return None
    return {"kind": "BBO", "venue": venue, "received_at_epoch_ns": received_ns,
            "source_at_epoch_ns": source_ns, "bid": bid, "ask": ask,
            "bid_size": bid_size, "ask_size": ask_size}


async def collect(venue: str, output, write_lock: asyncio.Lock, counts: Counter, end_ns: int) -> None:
    url, subscription = STREAMS[venue]
    while time.time_ns() < end_ns:
        try:
            async with websockets.connect(url, open_timeout=10, ping_interval=20) as stream:
                if subscription:
                    await stream.send(json.dumps(subscription))
                while time.time_ns() < end_ns:
                    remaining = max(0.1, min(10, (end_ns - time.time_ns()) / 1e9))
                    try:
                        message = await asyncio.wait_for(stream.recv(), timeout=remaining)
                    except asyncio.TimeoutError:
                        continue
                    received = time.time_ns()
                    if isinstance(message, bytes):
                        continue
                    row = normalize(venue, json.loads(message), received)
                    if row is not None:
                        async with write_lock:
                            output.write(json.dumps(row, separators=(",", ":")) + "\n")
                            counts[venue] += 1
        except (OSError, websockets.WebSocketException, ValueError) as exc:
            async with write_lock:
                output.write(json.dumps({"kind": "STREAM_ERROR", "venue": venue,
                                         "received_at_epoch_ns": time.time_ns(),
                                         "error_type": type(exc).__name__}) + "\n")
                counts[f"{venue}_errors"] += 1
            await asyncio.sleep(min(3, max(0, (end_ns - time.time_ns()) / 1e9)))


async def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--duration-secs", type=int, default=300)
    args = parser.parse_args()
    if not 30 <= args.duration_secs <= 1800:
        parser.error("duration must be 30..=1800 seconds")
    root = Path(os.environ.get("CRYPTO_RESEARCH_DATA_ROOT", r"E:\CryptoResearchDataLake"))
    bronze = root / "bronze" / "arcus_mm"
    if not bronze.is_dir():
        parser.error(f"research bronze path unavailable: {bronze}")
    run = f"hype_crossvenue_{time.time_ns()}"
    path = bronze / f"{run}.jsonl"
    counts: Counter = Counter()
    write_lock = asyncio.Lock()
    started = time.time_ns()
    end_ns = started + args.duration_secs * 1_000_000_000
    with path.open("w", encoding="utf-8", buffering=1) as output:
        output.write(json.dumps({"kind": "START", "run_id": run,
                                 "started_at_epoch_ns": started,
                                 "duration_secs": args.duration_secs,
                                 "timestamp_basis": "local receipt; source timestamps diagnostic"}) + "\n")
        await asyncio.gather(*(collect(venue, output, write_lock, counts, end_ns)
                               for venue in STREAMS))
    print(json.dumps({"status": "READ_ONLY_CAPTURE_COMPLETE", "path": str(path),
                      "counts": counts, "started_at_epoch_ns": started,
                      "ended_at_epoch_ns": time.time_ns()}))


if __name__ == "__main__":
    asyncio.run(main())
