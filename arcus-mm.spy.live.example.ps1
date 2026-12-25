# Copy to arcus-mm.live.ps1 and edit locally. Do not commit the private copy.
# The signing seed file must contain only the API-key seed hex, not a master wallet key.
$env:ARCUS_MM_LIVE_AUTHORIZED = "0" # Keep at 0 until you intentionally authorize live writes.
$env:ARCUS_MM_SIGNING_SEED_FILE = "C:\path\to\arcus-api-key-seed.txt"
$env:ARCUS_MM_ADDRESS = "0xYOUR_MASTER_ADDRESS"
$env:ARCUS_MM_ACCOUNT_INDEX = "0"
$env:ARCUS_MM_MARKET = "SPY-USD"

# Mandatory risk budgets. These example values are placeholders, not recommendations.
$env:ARCUS_MM_MAX_QUOTE_NOTIONAL_USD = "50"
$env:ARCUS_MM_MAX_INVENTORY_NOTIONAL_USD = "250"
$env:ARCUS_MM_MAX_DAILY_LOSS_USD = "10"
$env:ARCUS_MM_PROBE_MAX_ORDER_NOTIONAL_USD = "50"
$env:ARCUS_MM_PROBE_MAX_DAILY_LOSS_USD = "5"
$env:ARCUS_MM_MAX_EXIT_NOTIONAL_USD = "50"

# SPY replay candidate thresholds; the captured strict-queue replay had no fills. These are not profitability-validated.
$env:ARCUS_MM_TAKE_PROFIT_BPS = "8"
$env:ARCUS_MM_STOP_LOSS_BPS = "5"
$env:ARCUS_MM_TRAILING_DRAWDOWN_BPS = "15"
$env:ARCUS_MM_POSITION_TIMEOUT_SECS = "1800"

# Optional fallback cost ceilings used only if account stats has no fee tier.
# Account-specific /v1/account/stats fee data is refreshed automatically when available.
# Set both to explicit non-negative conservative bounds to enable probes without that fee data.
# $env:ARCUS_MM_MAKER_FEE_UPPER_BPS = "..."
# $env:ARCUS_MM_TAKER_FEE_UPPER_BPS = "..."

# Set the account leverage to 5x separately in Arcus; this runner does not alter leverage.
# The runner fetches market ID, tick, step, current fees, account risk and position itself.
# Production defaults are https://api.arcus.xyz and wss://api.arcus.xyz/v1/ws.
# Set these only for loopback integration, never to an untrusted host.
# $env:ARCUS_MM_REST_URL = "http://127.0.0.1:PORT"
# $env:ARCUS_MM_WS_URL = "ws://127.0.0.1:PORT/v1/ws"

$env:CRYPTO_RESEARCH_DATA_ROOT = "E:\CryptoResearchDataLake"
