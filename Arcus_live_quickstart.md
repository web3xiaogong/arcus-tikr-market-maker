# Arcus MM quick start

## AWS SOL acceptance and updates

The AWS host uses one versioned, static Linux container image. GitHub Actions builds the binary; the small host only packages the runtime image, so source compilation does not compete with other running services. On Windows, run the manual `Arcus MM Linux artifact` workflow on the intended commit, then update with `./ops/Update-ArcusAws.ps1 -RunId <successful-run-id>`. The update command verifies the workflow result, source commit and SHA256, transfers the binary and runtime files, builds a tagged image, and performs an authenticated **read-only** reconciliation and preflight. It does not start live trading. If application source changed after that workflow, build a new artifact first. The host's one-time private `.env.arcus-runtime` and `secrets/seed.hex` must already exist; keep the seed out of the repository. The container owns `data/bronze`, `data/normalized`, `data/gold`, `data/health` and `data/_work`. The host operator needs search permission on `secrets/` to verify that the mounted file exists, while the seed itself remains readable only by container UID 10001.

If GitHub Actions cannot allocate a runner, `./ops/Build-ArcusLocalLinux.ps1` builds the same static target in a pinned Rust 1.95 Docker image and writes the binary, source commit and SHA256 under `E:\CryptoResearchDataLake\_work\arcus_mm\artifacts`. Deploy its printed directory with `./ops/Update-ArcusAws.ps1 -LocalArtifactDir <directory> -RemoteRoot /home/ubuntu/arcus-mm-2`. This path uses the same hash and source checks and still performs only a read-only preflight after packaging on AWS.

The one-shot live acceptance entry is `ssh aws-35-76-28-72 'cd /home/ubuntu/arcus-mm && python3 aws_acceptance.py'`. It holds an account lock, checks flat reconciliation, captures account equity and net deposits, runs SOL for at most six minutes, then captures post-run account and order state. Results and logs are under `/home/ubuntu/arcus-mm/acceptance/<UTC run id>/`. Use `--preflight-only` for read-only inspection. There is no automatic restart. A preflight cannot verify the daily `scheduleCancel` trigger allowance; a 429 blocks live admission and must not be bypassed. An observed fill is required before calling the result a complete live lifecycle; a clean run with no fills is reported separately. Check any nonflat or unknown post-run state before another start.

On a clean stop, the runner now removes its scheduled account-wide cancel only after a fresh authoritative snapshot confirms no open orders. A failed removal is recorded and prevents an acceptance pass. This avoids wasting a daily cancel trigger after routine bounded runs if Arcus follows the documented Hyperliquid `scheduleCancel` semantics; Arcus-specific removal behavior is still unverified until a mainnet response. A genuine crash or lost connection should still let the scheduled cancel fire. Do not restart repeatedly after a trigger-quota 429.

The current Windows binary is `arcus-mm.exe`; the complete source archive is `arcus-tikr-live-ready.zip`. It contains the full tikr source tree plus this app, not an overlay patch. Live mode is an explicitly authorized signed-order path; this handoff did not submit any mainnet order.

## Configure once

Copy `arcus-mm.live.example.ps1` to `arcus-mm.live.ps1`. Edit the master address, account index, API-key seed file path, and risk ceilings. Keep the seed itself in the separate file; never paste it into this script or send it in chat. The example is intentionally disabled with `ARCUS_MM_LIVE_AUTHORIZED=0`. A SPY-specific template is available at `arcus-mm.spy.live.example.ps1` beside the launcher. Copy that file to `arcus-mm.live.ps1`; it sizes three price levels to a combined per-side quote budget, not three separate $50 budgets. Set 5x leverage separately in Arcus because the runner does not change account leverage.

Set `ARCUS_MM_LIVE_AUTHORIZED=1` only when you intend to permit signed live writes. Use a dedicated subaccount with no other active orders because Arcus dead-man cancellation applies to the whole subaccount. The runner fetches market ID/tick/step, time, account stats/fees, position, fills, and open orders automatically. If account stats has no fee tier, configure both explicit conservative fee ceilings to enable bounded probes; they are labeled configured cost bounds, never account-confirmed fees. Cold-start fill probability remains UNKNOWN; the live path therefore admits only bounded probes unless account observations support positive EV. Where venue minimums permit, three quote levels split the side budget 50/30/20; smaller budgets use the feasible one or two nearest levels. Only the center level can inherit a future fill model, and the outer levels remain UNKNOWN until separately calibrated. A 10-second source-age limit pauses on older timestamped snapshots; Arcus deltas often omit timestamps, so they are admitted only after contiguous sequence validation.

`CRYPTO_RESEARCH_DATA_ROOT` is fixed by this launcher to `E:\CryptoResearchDataLake`; the root must already exist. The launcher creates its required `health\arcus_mm` and `_work\arcus_mm\locks` subdirectories and fails closed if E: is unavailable.

## Start and supervise one subaccount

The SOL/HYPE entry accepts one market per Arcus subaccount. `scheduleCancel` is subaccount-wide, and each market process refreshes it independently; running two market processes against the same subaccount can cancel each other's orders and duplicate account requests. Keep the subaccount dedicated to this bot and run only one market on it:

```powershell
.\Start-ArcusMm-SOL-HYPE.ps1 -Market SOL-USD
# Or choose HYPE for this subaccount instead:
.\Start-ArcusMm-SOL-HYPE.ps1 -Market HYPE-USD
# A bounded live lifecycle uses -DurationSecs 60..900, for example 360.
```

The entry first runs `reconcile-state` against Arcus and requires an authoritative flat account with no open orders, then runs the read-only preflight. It holds a per-subaccount supervisor lock, starts one continuous `arcus-mm live` process, and updates `health\arcus_mm\supervisor_<run-id>.json` every five seconds. Child stdout and stderr are saved beside it. It does not automatically restart an exited process. Before restarting after an interruption, inspect the supervisor and child health records and logs, run `Start-ArcusMm-SOL-HYPE.ps1 -ReconcileState`, and resolve any residual position or unknown order. Every normal start repeats the authoritative reconciliation and preflight.

This foreground supervisor is not a boot service. Host restart, supervisor termination, and lost network access still require an operator to verify the child and authoritative account state before resuming. The local loopback acceptance does not validate mainnet 429 recovery, ambiguous order acknowledgments, or unattended restart; do not label the deployment as continuously stable on that evidence alone.

Use Ctrl+C in the supervisor console to signal the child as well. The live process then cancels owned quotes, reconciles, and attempts its existing reduce-only close path. The supervisor waits up to 15 seconds for that shutdown; if the child remains alive, the health record says `CHILD_STILL_RUNNING`. Do not start another process while that child or an unresolved account state remains. To switch SOL/HYPE on one subaccount, stop the current market, confirm its child status and account reconciliation, then start the other market.

To run SOL and HYPE at the same time, configure different `ARCUS_ACCOUNT_INDEX` values in separate private environment files and launch each market with its own `-EnvFile` in a separate console. Each subaccount must pass its own API-key identity check and have its own intended collateral and risk limits. The account-level lock prevents two instances of this entry from supervising the same configured subaccount; the live binary also enforces a subaccount-wide lock.

`-PreflightOnly -Market SOL-USD` (or `-StatusOnly -Market HYPE-USD`) checks one market without starting a process. `-ReconcileState` reconciles SOL then HYPE sequentially and never starts a live process. Reports, durable order intents, locks, supervisor state, and child logs go under `E:\CryptoResearchDataLake\health` and `_work`.

## SOL/HYPE fill and EV evidence

Run `py -3 .\scripts\analyze_arcus_mm_runs.py` to audit controlled run journals. Pass one or more `ACCOUNT_FILL_SNAPSHOT` JSONL files to summarize actual recent fills, paid fees, and closed-window realized PnL excluding funding. The report estimates fill probability only from complete linked order lifecycles and reports side/layer/horizon confidence intervals; incomplete lifecycles stay `UNKNOWN`. Post-fill markout is not round-trip EV, and aggregate L2 queue ahead is only an estimate.

For a run with `PUBLIC_TRADE` events, run `py -3 .\scripts\analyze_arcus_quote_opportunities.py <controlled_events.jsonl>`. It joins public prints to submitted, modified and cancel-requested quote intervals, reports touch versus strict trade-through by side and tier, and compares a hypothetical at-best quote with the current quote. Five- and thirty-second net figures assume taker exit at the later observed BBO and a configurable exit-slippage cost. They are opportunity proxies, not observed fills or a calibrated fill probability. The live START record supplies account-confirmed fees when available; otherwise pass explicit `--maker-fee-bps` and `--taker-fee-bps` assumptions.

After stopping all live processes, `Start-ArcusMm-SOL-HYPE.ps1 -ReconcileState` performs authenticated read-only reconciliation. It archives unresolved local intents only when the authoritative account is verified flat with no open orders, and it never starts the live loop. The current fill snapshot is in `E:\CryptoResearchDataLake\_work\arcus_mm\fill_audit_20261002`.

## Current source verification

- `cargo test -p arcus-mm -p tikr-arcus`: 5 app tests and 55 Arcus lifecycle/auth/strategy tests passed on the current source, including REST-reconciled duplicate fill handling.
- The current live launcher uses `target\release\arcus-mm.exe`; build it with `cargo build --release -p arcus-mm` after source edits.
- The modified executable passed `mock-probe` using local mocks. Running `live` without credentials returned `BLOCKED_NO_NETWORK_WRITES`; no live order or authenticated endpoint was used.
- The earlier 12-check loopback wire pass was run against the previous binary and is retained as `Arcus_live_wire_acceptance_pre_review.json`. It has not been repeated against this modified source.
- SPY PnL and queue fill probability remain unproven. A prior 15-minute SPY exact-queue replay had 0 maker fills across 3,901 book snapshots and 726 public trades; it is historical replay evidence, not this build's OOS result.
