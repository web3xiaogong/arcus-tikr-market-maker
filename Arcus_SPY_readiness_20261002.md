# Arcus SPY Readiness Review — 2026-10-02

## Decision

The source now has a more complete Arcus execution loop, but it is **not yet demonstrated as a stable or profitable SPY market maker**. Keep live authorization off. The available SPY data argues against claiming readiness: a strict queue replay placed 18 entry orders over 15 minutes but recorded zero maker fills; a shorter earlier slice produced two partial sell fills and negative mark-to-mid PnL.

## Market evidence available

- Arcus public market metadata currently returns `SPY-USD`, market ID 23, tick size `$0.01`, quantity step `0.0000001`, minimum size `0.001` and minimum notional `$5`.
- The 2026-10-01 liquidity snapshot reports 24-hour volume `$21.68m`, 41,083 trades, `$2.34m` open interest, a `0.1302 bp` quoted spread, maker fee `0 bp`, and taker fee `2.25 bp`. One taker fee is about 17.3 times the full displayed spread.
- The strict-queue 15-minute SPY replay had 3,901 book snapshots, 726 public trades and 18 submitted entries. It saw 47 exact-quote trade events and 10.168 base units of displayed queue depletion, but no queue cleared and no maker order filled.
- The earlier 3-minute slice did fill twice on the sell side: `$50` total maker notional, `-$0.0390` mark-to-mid after maker fees, and `-0.7211 bp` mean 1/5/15-second markout. The displayed estimated taker exit fee was another `$0.0113`, before spread/depth slippage.
- The strategy now caps the **combined per-side budget at `$50`**, split 50/30/20. This is distinct from the earlier strict-queue dataset, whose three levels were each `$50`.

## Changes in this source

- Fixed position timeout measurement. New inventory gets a monotonic age clock; inventory already present at startup with unknown age is treated as timed out. The timeout is configurable.
- Added three passive price levels per side, allocated from one per-side budget at 0, 2 and 4 ticks. Outer levels remain EV `UNKNOWN` until their own fill model exists.
- Added source timestamp handling that accepts untimestamped Arcus deltas only after sequence validation and pauses/cancels makers for timestamped snapshots older than 10 seconds. The existing 1-hour capture measured snapshot lag up to 8.60 seconds; a stricter 2-second gate would have blocked this feed.
- Graceful stop now cancels owned entries and attempts reduce-only IOC flattening using a fresh Arcus BBO for up to 10 seconds. The final account reconciliation still reports residual inventory if IOC or connectivity prevents a complete close.
- Added a SPY sample configuration with 5x account-leverage instructions, `$50` combined quote budget, `$250` inventory notional cap, and configurable `8 bp` take-profit / `5 bp` stop / 30-minute timeout. These thresholds are replay candidates, not validated optimums.

## Verification and remaining gap

`cargo test -p arcus-mm -p tikr-arcus` passed 2 app tests and 46 Arcus tests after the replay changes. Release build and offline `mock-probe` passed, including partial-fill de-duplication, reduce-only exit, and final zero mock position. The modified executable's `live` command, with no credentials, returned `BLOCKED_NO_NETWORK_WRITES`; no real order was sent and no live process is running.

The modified executable parsed the 2026-10-01 SPY normalized replay: 3,005 total records, 2,602 full book snapshots, 403 public trades, and 2,602 causal policy decisions. It saw no sequence gaps (these are full snapshots, not deltas). With fill probability left `UNKNOWN`/0, no positive-EV quote candidate was admitted. With a deliberately assumed 10% fill probability, the 0%-taker-exit scenario had 2,537 bid and 2,598 ask positive-EV center-tier candidates, but the 10%-taker-exit scenario had zero; at an assumed 100% fill probability, all cost scenarios produced candidates. These are model sensitivity results only: neither the 10% nor 100% fill assumption is calibrated, and no fills or PnL were simulated. The strict-queue SPY replay independently recorded zero fills. The outer two tiers remain `EV UNKNOWN` and can only be bounded probes if live cost/probe budgets permit them.

The earlier 390,539-frame BTC replay exercised 327,284 decisions and one sequence-gap resnapshot. It validates a BTC raw-feed path, not SPY economics. This build still lacks a calibrated fill probability for each side/price level, and cannot establish a stable positive edge.

**Today’s deliverable is a safer, configurable, three-level execution candidate—not an evidence-backed stable-profit system.** The key blocker is not another code feature: the captured SPY queue/markout results do not currently show a fill-and-exit edge after the account’s taker costs.
