use std::{str::FromStr, sync::Arc, time::{Duration, Instant, SystemTime, UNIX_EPOCH}};

use async_trait::async_trait;
use futures::{stream::BoxStream,StreamExt};
use reqwest::Method;
use rust_decimal::Decimal;
use serde_json::{json, Value};
use thiserror::Error;
use crate::{admit_order_for, admit_order_replacing, ArcusSigner, ArcusWsClient, ArcusWsTransport, CancelPayload, ModifyPayload, OrderLedger, OrderPhase, OrderPurpose, PaperFill, PlacePayload, RiskLimits, SendBlock};

const MAINNET_REST: &str = "https://api.arcus.xyz";
const MAINNET_WS: &str = "wss://api.arcus.xyz/v1/ws";

#[derive(Debug, Clone)]
pub struct HttpRequest {
    pub method: String,
    pub path: String,
    pub query: Vec<(String, String)>,
    pub headers: Vec<(String, String)>,
    pub body: Option<Value>,
}
#[derive(Debug, Clone)]
pub struct HttpResponse { pub status: u16, pub body: Value }

#[async_trait]
pub trait ArcusHttp: Send + Sync {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, String>;
}

pub struct ReqwestArcusHttp { client: reqwest::Client, base: String }
impl ReqwestArcusHttp {
    pub fn new(base: &str) -> Result<Self, reqwest::Error> {
        let client=reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()?;
        Ok(Self { client, base: base.trim_end_matches('/').into() })
    }
}
#[async_trait]
impl ArcusHttp for ReqwestArcusHttp {
    async fn execute(&self, request: HttpRequest) -> Result<HttpResponse, String> {
        let method = Method::from_bytes(request.method.as_bytes()).map_err(|e| e.to_string())?;
        let mut builder = self.client.request(method, format!("{}{}", self.base, request.path));
        if !request.query.is_empty() { builder = builder.query(&request.query); }
        for (name, value) in request.headers { builder = builder.header(name, value); }
        if let Some(body) = request.body { builder = builder.json(&body); }
        let response = builder.send().await.map_err(|e| e.to_string())?;
        let status = response.status().as_u16();
        let bytes = response.bytes().await.map_err(|e| e.to_string())?;
        let body = serde_json::from_slice(&bytes).unwrap_or_else(|_| json!({"raw_body": String::from_utf8_lossy(&bytes)}));
        Ok(HttpResponse { status, body })
    }
}

#[derive(Debug, Clone)]
pub struct ArcusAuthConfig {
    pub rest_base: String,
    pub ws_url: String,
    pub address: String,
    pub account_index: u32,
    pub market: String,
    pub market_id: u64,
    pub tick_size: Decimal,
    pub step_size: Decimal,
    pub max_order_size: Decimal,
    /// Research assumptions only; never establish account fee confirmation.
    pub research_maker_fee_bps: Option<Decimal>,
    pub research_taker_fee_bps: Option<Decimal>,
    pub risk_limits: RiskLimits,
}
impl ArcusAuthConfig {
    /// Read a future live-session configuration. Missing authorization or fee data fails closed.
    pub fn from_env() -> Result<(Self, ArcusSigner), AuthError> {
        let value = |name: &str| std::env::var(name).map_err(|_| AuthError::Config(format!("missing {name}")));
        let seed = if let Ok(path)=std::env::var("ARCUS_MM_SIGNING_SEED_FILE") {
            std::fs::read_to_string(path).map_err(|e|AuthError::Config(format!("cannot read ARCUS_MM_SIGNING_SEED_FILE: {e}")))?.trim().to_owned()
        } else { value("ARCUS_MM_SIGNING_SEED_HEX")? };
        let authorized = value("ARCUS_MM_LIVE_AUTHORIZED")? == "1";
        let address = value("ARCUS_MM_ADDRESS")?;
        let account_index = value("ARCUS_MM_ACCOUNT_INDEX")?.parse().map_err(|_| AuthError::Config("invalid ARCUS_MM_ACCOUNT_INDEX".into()))?;
        let market = value("ARCUS_MM_MARKET")?;
        // The runner fills these from the current official /v1/markets response.
        let market_id = optional_u64_env("ARCUS_MM_MARKET_ID")?.unwrap_or(0);
        let tick_size = optional_dec_env("ARCUS_MM_TICK_SIZE")?.unwrap_or(Decimal::ZERO);
        let step_size = optional_dec_env("ARCUS_MM_STEP_SIZE")?.unwrap_or(Decimal::ZERO);
        let max_quote_notional = dec_env("ARCUS_MM_MAX_QUOTE_NOTIONAL_USD")?;
        let max_inventory_notional = dec_env("ARCUS_MM_MAX_INVENTORY_NOTIONAL_USD")?;
        let max_daily_loss = dec_env("ARCUS_MM_MAX_DAILY_LOSS_USD")?;
        let max_probe_notional=optional_dec_env("ARCUS_MM_PROBE_MAX_ORDER_NOTIONAL_USD")?.unwrap_or(Decimal::ZERO);
        let max_probe_daily_loss=optional_dec_env("ARCUS_MM_PROBE_MAX_DAILY_LOSS_USD")?.unwrap_or(Decimal::ZERO);
        let max_exit_notional=optional_dec_env("ARCUS_MM_MAX_EXIT_NOTIONAL_USD")?.unwrap_or(max_quote_notional);
        let research_maker_fee_bps = optional_dec_env("ARCUS_MM_MAKER_FEE_UPPER_BPS")?.or(optional_dec_env("ARCUS_MM_RESEARCH_MAKER_FEE_BPS")?);
        let research_taker_fee_bps = optional_dec_env("ARCUS_MM_TAKER_FEE_UPPER_BPS")?.or(optional_dec_env("ARCUS_MM_RESEARCH_TAKER_FEE_BPS")?);
        let signer = ArcusSigner::from_seed_hex(&seed).map_err(|e| AuthError::Config(e.to_string()))?;
        let rest_base=std::env::var("ARCUS_MM_REST_URL").unwrap_or_else(|_|MAINNET_REST.into());
        let ws_url=std::env::var("ARCUS_MM_WS_URL").unwrap_or_else(|_|MAINNET_WS.into());
        let config = Self {
            rest_base, ws_url, address, account_index, market, market_id,
            tick_size, step_size, max_order_size:Decimal::MAX, research_maker_fee_bps, research_taker_fee_bps,
            risk_limits: RiskLimits { max_quote_notional, max_inventory_notional, max_daily_loss,
                max_probe_notional,max_probe_daily_loss,max_exit_notional,probe_costs_budgeted:research_maker_fee_bps.is_some()&&research_taker_fee_bps.is_some(),
                account_fees_confirmed: false, reconciled: false, live_authorized: authorized },
        };
        config.validate_identity_and_risk()?;
        Ok((config, signer))
    }
    fn validate_identity_and_risk(&self) -> Result<(), AuthError> {
        if self.address.len()!=42 || !self.address.starts_with("0x") || !self.address[2..].bytes().all(|b|b.is_ascii_hexdigit()) { return Err(AuthError::Config("invalid master address".into())); }
        if self.account_index>9 || self.market.is_empty() { return Err(AuthError::Config("invalid account or market identity".into())); }
        if self.risk_limits.max_quote_notional<=Decimal::ZERO||self.risk_limits.max_inventory_notional<=Decimal::ZERO||self.risk_limits.max_daily_loss<=Decimal::ZERO { return Err(AuthError::Config("positive risk budgets are required".into())); }
        if self.risk_limits.max_probe_notional<Decimal::ZERO||self.risk_limits.max_probe_daily_loss<Decimal::ZERO||self.risk_limits.max_exit_notional<=Decimal::ZERO{return Err(AuthError::Config("probe/exit budgets cannot be negative and exit notional must be positive".into()));}
        Ok(())
    }
    fn validate(&self)->Result<(),AuthError>{
        self.validate_identity_and_risk()?;
        if self.market_id==0||self.tick_size<=Decimal::ZERO||self.step_size<=Decimal::ZERO||self.max_order_size<=Decimal::ZERO{return Err(AuthError::Config("market id/tick/step must be loaded from official metadata before opening an account session".into()))}
        Ok(())
    }
    pub fn set_market_metadata(&mut self,market_id:u64,tick_size:Decimal,step_size:Decimal)->Result<(),AuthError>{
        if market_id==0||tick_size<=Decimal::ZERO||step_size<=Decimal::ZERO{return Err(AuthError::Config("official market id/tick/step must be positive".into()))}
        self.market_id=market_id;self.tick_size=tick_size;self.step_size=step_size;self.max_order_size=self.risk_limits.max_quote_notional/tick_size;
        Ok(())
    }
}

/// Account-specific fee evidence supplied by a separately audited account read.
/// Public tier tables and environment assumptions are not accepted as proof.
#[derive(Debug, Clone, serde::Deserialize)]
#[serde(rename_all="camelCase")]
pub struct AccountFeeSnapshot {
    pub account_address: String,
    pub account_index: u32,
    pub market_id: u64,
    pub maker_fee_bps: Decimal,
    pub taker_fee_bps: Decimal,
    pub observed_at_epoch_ns: u64,
    pub source: String,
}

#[derive(Debug, Clone)]
pub struct AccountOrder { pub order_id: String, pub client_id: Option<String>, pub signed_remaining: Decimal }
#[derive(Debug, Clone)]
pub struct AccountFill { pub trade_id: String, pub order_ref: String, pub is_buy: bool, pub quantity: Decimal, pub price: Decimal, pub fee_paid: Option<Decimal>, pub closed_pnl: Option<Decimal>, pub timestamp_micros: Option<u64> }
#[derive(Debug, Clone)]
pub struct AccountSnapshot {
    pub net_position: Decimal,
    pub average_entry_price: Decimal,
    pub open_orders: Vec<AccountOrder>,
    /// Active orders across the subaccount not owned by this controller. DMS is
    /// subaccount-wide, so any nonzero value blocks arming it.
    pub non_owned_open_order_count:u64,
    pub recent_fills: Vec<AccountFill>,
    pub account_equity: Option<Decimal>,
    pub net_deposits: Option<Decimal>,
    pub position_units_verified: bool,
    pub position_units_diagnostic: Option<String>,
}
// Account equity fields are required to compute a persistent loss window. They
// remain optional because Arcus can omit account stats while its fee store is
// degraded; callers must treat missing values as UNKNOWN.
#[derive(Debug, Clone)]
pub struct OrderRequest { pub client_id: String, pub price: Decimal, pub quantity: Decimal, pub is_buy: bool, pub reduce_only: bool, pub purpose:OrderPurpose, pub expected_net_bps:Option<Decimal>, pub good_til_time_micros: u64 }
#[derive(Debug, Clone)]
pub struct ActualRiskInput { pub daily_cash_pnl: Option<Decimal>, pub pnl_is_authoritative: bool }
#[derive(Debug, Clone)]
pub struct SubmissionReceipt { pub http_status: u16, pub client_id: String, pub order_id: Option<String>, pub phase: OrderPhase, pub body: Value }

#[derive(Debug, Error)]
pub enum AuthError {
    #[error("Arcus account configuration rejected: {0}")]
    Config(String),
    #[error("Arcus request failed: {0}")]
    Transport(String),
    #[error("Arcus HTTP {status}: {body}")]
    Http { status: u16, body: String },
    #[error("Arcus account response was incomplete or malformed: {0}")]
    Parse(String),
    #[error("order blocked at signing boundary: {0:?}")]
    Risk(SendBlock),
    #[error("account snapshot missing or stale")]
    StaleSnapshot,
    #[error("private API key does not match the configured public account address")]
    ApiKeyAddressMismatch,
    #[error("Arcus private/public stream access blocked: {0}")]
    AccessBlocked(String),
}

/// Authenticated account/execution path. It is configured only when explicitly enabled and
/// every order is risk-checked at the final signing/submission boundary.
pub struct AuthArcusSession<T: ArcusHttp> {
    config: ArcusAuthConfig,
    signer: ArcusSigner,
    http: T,
    ledger: OrderLedger,
    snapshot: Option<AccountSnapshot>,
    snapshot_at: Option<Instant>,
    account_fees: Option<(AccountFeeSnapshot, Instant)>,
    fee_checked_at: Option<Instant>,
    server_time_offset_ns: i128,
    time_sync_at: Option<Instant>,
    ws_rpc: Option<Arc<dyn ArcusWsTransport>>,
    deadman_armed: bool,
}
impl<T: ArcusHttp> AuthArcusSession<T> {
    pub fn new(config: ArcusAuthConfig, signer: ArcusSigner, http: T) -> Result<Self, AuthError> {
        config.validate()?;
        if signer.api_key().is_empty() { return Err(AuthError::Config("empty API key".into())); }
        Ok(Self { config, signer, http, ledger: OrderLedger::default(), snapshot: None, snapshot_at: None, account_fees: None, fee_checked_at: None, server_time_offset_ns:0, time_sync_at:None, ws_rpc: None, deadman_armed:false })
    }
    pub fn ledger(&self) -> &OrderLedger { &self.ledger }
    pub fn account_snapshot(&self)->Option<&AccountSnapshot>{self.snapshot.as_ref()}
    pub fn invalidate_snapshot(&mut self){self.snapshot_at=None;}
    pub fn account_is_fresh(&self)->bool{self.current_limits().reconciled}
    pub fn api_key(&self) -> String { self.signer.api_key() }
    /// Restore a persisted unresolved intent before REST reconciliation. It is
    /// conservatively UNKNOWN until Arcus proves a live or terminal state.
    pub fn restore_unknown_intent(&mut self,client_id:String,signed_quantity:Decimal,order_id:Option<String>)->Result<(),AuthError>{
        if client_id.is_empty()||signed_quantity.is_zero(){return Err(AuthError::Parse("persisted order intent is incomplete".into()))}
        self.ledger.register_intent(client_id.clone(),signed_quantity);
        if order_id.is_some(){self.ledger.acknowledge(&client_id,order_id).map_err(|e|AuthError::Parse(e.to_string()))?;}
        self.ledger.mark_unknown(&client_id).map_err(|e|AuthError::Parse(e.to_string()))?;
        Ok(())
    }
    pub fn set_ws_transport(&mut self, ws:Arc<dyn ArcusWsTransport>){self.ws_rpc=Some(ws);}
    /// Install an auditable account-specific fee read. The caller supplies the
    /// actual response identity and source; this method does not infer a tier.
    pub fn set_account_fee_snapshot(&mut self, snapshot: AccountFeeSnapshot) -> Result<(), AuthError> {
        let now=now_ns();
        if !snapshot.account_address.eq_ignore_ascii_case(&self.config.address)
            || snapshot.account_index!=self.config.account_index || snapshot.market_id!=self.config.market_id
        { return Err(AuthError::Parse("account fee evidence identity mismatch".into())); }
        if snapshot.source.trim().is_empty() || snapshot.source.to_ascii_lowercase().contains("feetiers")
            || snapshot.observed_at_epoch_ns>now.saturating_add(5_000_000_000)
            || now.saturating_sub(snapshot.observed_at_epoch_ns)>60_000_000_000
        { return Err(AuthError::Parse("account fee evidence is unknown, stale, public-only, or invalid".into())); }
        self.account_fees=Some((snapshot,Instant::now()));
        self.fee_checked_at=Some(Instant::now());
        Ok(())
    }
    pub fn account_fee_snapshot(&self)->Option<&AccountFeeSnapshot>{self.account_fees.as_ref().map(|(snapshot,_)|snapshot)}

    /// Check the registered, active Ed25519 key against Arcus' public registry.
    /// This never creates or changes keys.
    pub async fn validate_api_key_identity(&self)->Result<(),AuthError>{
        let keys=self.get("/v1/apiKeys",vec![
            ("address".into(),self.config.address.to_lowercase()),
            ("accountIndex".into(),self.config.account_index.to_string()),
        ]).await?;
        let rows=keys.get("apiKeys").and_then(Value::as_array).ok_or_else(||AuthError::Parse("API key registry response missing apiKeys".into()))?;
        let expected=normalize_hex(&self.signer.api_key());
        let now_ms=now_ns()/1_000_000;
        let found=rows.iter().any(|row|{
            let key=row.get("apiKey").and_then(Value::as_str).map(normalize_hex);
            let status=row.get("status").and_then(Value::as_str)==Some("ACTIVE");
            let owner=row.get("address").and_then(Value::as_str).is_some_and(|v|v.eq_ignore_ascii_case(&self.config.address));
            let all=row.get("allSubaccounts").and_then(Value::as_bool)==Some(true);
            let account=row.get("accountIndex").and_then(Value::as_u64)==Some(self.config.account_index as u64);
            let scope=all||account;
            let not_expired=row.get("validUntil").and_then(Value::as_u64).is_none_or(|expiry|expiry==0||expiry>now_ms);
            key.as_deref()==Some(expected.as_str())&&status&&owner&&scope&&not_expired
        });
        if found{Ok(())}else{Err(AuthError::ApiKeyAddressMismatch)}
    }

    /// Synchronize the signing clock from Arcus' public `/v1/time` endpoint.
    pub async fn sync_server_time(&mut self)->Result<(),AuthError>{
        let before=now_ns();let response=self.get("/v1/time",vec![]).await?;let after=now_ns();
        let server=response.get("timeNs").and_then(integer_value).ok_or_else(||AuthError::Parse("/v1/time response missing numeric timeNs".into()))? as i128;
        let midpoint=((before as i128)+(after as i128))/2;
        self.server_time_offset_ns=server-midpoint;self.time_sync_at=Some(Instant::now());Ok(())
    }
    async fn ensure_server_time(&mut self)->Result<(),AuthError>{
        if self.time_sync_at.is_none_or(|at|at.elapsed()>Duration::from_secs(30)){self.sync_server_time().await?;}
        Ok(())
    }
    fn signed_now_ns(&self)->u64{((now_ns() as i128)+self.server_time_offset_ns).clamp(0,u64::MAX as i128) as u64}

    /// Refresh account-specific fee evidence from Arcus' public account-stats
    /// endpoint. Missing feeTier is an explicit UNKNOWN, never zero-fee proof.
    pub async fn refresh_account_fee(&mut self)->Result<Option<AccountFeeSnapshot>,AuthError>{
        let stats=self.get("/v1/account/stats",vec![
            ("address".into(),self.config.address.to_lowercase()),
            ("include".into(),"feeTier".into()),
        ]).await?;
        self.fee_checked_at=Some(Instant::now());
        let Some(tier)=stats.get("tradingFeeTier") else {
            self.account_fees=None;
            return Ok(None);
        };
        let maker_ppm=signed_integer_value(tier.get("makerFeePpm")).ok_or_else(||AuthError::Parse("tradingFeeTier.makerFeePpm missing or invalid".into()))?;
        let taker_ppm=signed_integer_value(tier.get("takerFeePpm")).ok_or_else(||AuthError::Parse("tradingFeeTier.takerFeePpm missing or invalid".into()))?;
        let snapshot=AccountFeeSnapshot{
            account_address:self.config.address.clone(), account_index:self.config.account_index,
            market_id:self.config.market_id,
            maker_fee_bps:Decimal::from(maker_ppm)/Decimal::from(100),
            taker_fee_bps:Decimal::from(taker_ppm)/Decimal::from(100),
            observed_at_epoch_ns:now_ns(), source:"GET /v1/account/stats?include=feeTier".into(),
        };
        self.set_account_fee_snapshot(snapshot.clone())?;
        Ok(Some(snapshot))
    }

    async fn refresh_account_fee_if_due(&mut self)->Result<(),AuthError>{
        if self.fee_checked_at.is_some_and(|at|at.elapsed()<Duration::from_secs(30)){return Ok(())}
        // Fee-store downtime must not prevent account reconciliation or reduce-only
        // risk exits. It does remove fee confirmation, which blocks new exposure.
        if self.refresh_account_fee().await.is_err(){self.account_fees=None;self.fee_checked_at=Some(Instant::now());}
        Ok(())
    }

    /// Fetch all three authoritative sources; only a complete response replaces local risk state.
    pub async fn reconcile(&mut self) -> Result<AccountSnapshot, AuthError> {
        let base_query=vec![("address".into(),self.config.address.to_lowercase()),("accountIndex".into(),self.config.account_index.to_string()),("market".into(),self.config.market.clone())];
        let account=self.get("/v1/account",base_query.clone()).await?;
        let positions=self.get("/v1/positions",base_query.clone()).await?;
        let orders=self.get("/v1/openOrders",base_query.iter().filter(|(key,_)|key!="market").cloned().collect()).await?;
        let fills=self.get("/v1/fills",base_query).await?;
        let mut snapshot=parse_account_snapshot_with_account(self.config.market_id,&account,&positions,&orders,&fills)?;
        if let Some(row)=positions.get("positions").and_then(Value::as_object).and_then(|rows|rows.get(&self.config.market_id.to_string())) {
            let(entry,size)=(snapshot.average_entry_price,snapshot.net_position);
            let(verified,note)=position_units_with_market_step(row,size,entry,self.config.step_size);
            snapshot.position_units_verified=verified;
            if note.is_some(){snapshot.position_units_diagnostic=note;}
        }
        // A REST open-order snapshot may prove an OPEN/PARTIAL order disappeared
        // between snapshots. Keep every nonterminal prior order in reconciliation
        // so a delayed fill/order event cannot lose its client/server ID mapping.
        let unresolved:Vec<_>=self.ledger.exposures().filter(|o|!matches!(o.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected)).cloned().collect();
        let terminal:Vec<_>=self.ledger.exposures().filter(|o|matches!(o.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected)).cloned().collect();
        let mut ledger=OrderLedger::default();
        ledger.confirm_position(snapshot.net_position,snapshot.average_entry_price);
        ledger.retain_accounting_from(&self.ledger);
        for fill in &snapshot.recent_fills{ledger.mark_trade_seen(fill.trade_id.clone());}
        for old in &terminal{ledger.retain_terminal(old);}
        for order in &snapshot.open_orders {
            // Some account snapshots omit clientId. Reuse the local ID when the
            // server order ID matches so strategy working slots remain addressable.
            let local_client_id=self.ledger.exposures().find(|old|old.order_id.as_deref()==Some(order.order_id.as_str())).map(|old|old.client_id.clone());
            let key=order.client_id.clone().or(local_client_id).unwrap_or_else(||order.order_id.clone());
            let previous=self.ledger.exposures().find(|old|old.client_id==key||old.order_id.as_deref()==Some(order.order_id.as_str()));
            ledger.confirm_open_remainder(key,order.order_id.clone(),order.signed_remaining,previous);
        }
        let mut terminal_status=std::collections::HashMap::new();
        for old in &unresolved {
            let proven_open=snapshot.open_orders.iter().any(|order|order.client_id.as_deref()==Some(old.client_id.as_str())||order.order_id==old.order_id.as_deref().unwrap_or(""));
            if !proven_open {
                if let Some(order_id)=old.order_id.as_deref(){
                    let path=format!("/v1/order/{}",url_path_segment(order_id));
                    let query=vec![("address".into(),self.config.address.to_lowercase()),("accountIndex".into(),self.config.account_index.to_string())];
                    if let Ok(response)=self.get(&path,query).await{
                        let order=response.get("order").unwrap_or(&response);
                        if let Some(status)=order.get("status").and_then(Value::as_str){
                            if matches!(status.to_ascii_uppercase().as_str(),"FILLED"|"CANCELED"|"CANCELLED"|"REJECTED"){
                                terminal_status.insert(old.client_id.clone(),status.to_owned());
                            }
                        }
                    }
                }
                if let Some(status)=terminal_status.get(&old.client_id){
                    ledger.register_intent(old.client_id.clone(),old.signed_remaining);
                    let _=ledger.acknowledge(&old.client_id,old.order_id.clone());
                    ledger.order_event(&old.client_id,status,None).map_err(|e|AuthError::Parse(e.to_string()))?;
                }else{ledger.retain_unknown(old);}
            }
        }
        self.ledger=ledger;
        self.snapshot=Some(snapshot.clone());
        self.snapshot_at=Some(Instant::now());
        self.refresh_account_fee_if_due().await?;
        Ok(snapshot)
    }

    /// Open one persistent socket multiplexing account events, market events and RPC.
    pub async fn connect_control_stream(&mut self)->Result<BoxStream<'static,Value>,AuthError>{
        let ws=ArcusWsClient::connect(&self.config.ws_url).await.map_err(AuthError::Transport)?;
        let mut events=ws.events();
        for channel in ["positions","orders","userFills"] {
            ws.subscribe(channel,&self.config.address.to_lowercase(),json!({"accountIndex":self.config.account_index,"market":self.config.market,"nFills":500})).await.map_err(AuthError::Transport)?;
        }
        ws.subscribe("l2OrderbookUpdates",&self.config.market,json!({"nLevels":100})).await.map_err(AuthError::Transport)?;
        ws.subscribe("trades",&self.config.market,json!({})).await.map_err(AuthError::Transport)?;
        self.ws_rpc=Some(Arc::new(ws.clone()));
        let mut pending=Vec::new();
        let expected=["positions","orders","userFills","l2OrderbookUpdates","trades"];
        let mut acknowledged=std::collections::HashSet::new();
        tokio::time::timeout(Duration::from_secs(10),async{
            while acknowledged.len()<expected.len(){
                let event=events.next().await.ok_or_else(||AuthError::Transport("Arcus WS event reader ended before subscriptions were confirmed".into()))?;
                if event.get("type").and_then(Value::as_str)==Some("error"){
                    let message=event.get("message").and_then(Value::as_str).unwrap_or("subscription rejected");
                    return Err(AuthError::AccessBlocked(message.into()))
                }
                if event.get("type").and_then(Value::as_str)==Some("subscribed"){
                    let channel=event.get("channel").and_then(Value::as_str).unwrap_or("");
                    if expected.contains(&channel){
                        if ["positions","orders","userFills"].contains(&channel){
                            if event.get("id").and_then(Value::as_str).map(|v|!v.eq_ignore_ascii_case(&self.config.address)).unwrap_or(true)
                                ||event.get("accountIndex").and_then(Value::as_u64)!=Some(self.config.account_index as u64){
                                return Err(AuthError::AccessBlocked(format!("{channel} subscription ack account identity mismatch")))
                            }
                        }
                        acknowledged.insert(channel.to_owned());
                    }
                }
                pending.push(event);
            }
            Ok::<(),AuthError>(())
        }).await.map_err(|_|AuthError::Transport("timed out waiting for all Arcus subscriptions; no orders should be sent".into()))??;
        Ok(Box::pin(futures::stream::iter(pending).chain(events)))
    }
    pub async fn resubscribe_market_data(&self)->Result<(),AuthError>{
        let ws=self.ws_rpc.as_ref().ok_or_else(||AuthError::Transport("shared WS connection is not active".into()))?;
        ws.subscribe("l2OrderbookUpdates",&self.config.market,json!({"nLevels":100})).await.map_err(AuthError::Transport)?;
        ws.subscribe("trades",&self.config.market,json!({})).await.map_err(AuthError::Transport)
    }

    /// Apply an asynchronous account event. Unmatched fills/orders fail closed for reconciliation.
    pub fn apply_account_event(&mut self,event:&Value)->Result<(),AuthError>{
        if event.get("accountIndex").and_then(Value::as_u64)!=Some(self.config.account_index as u64) { return Err(AuthError::Parse("accountIndex missing or mismatched".into())); }
        if event.get("id").and_then(Value::as_str).map(|s|!s.eq_ignore_ascii_case(&self.config.address)).unwrap_or(true) { return Err(AuthError::Parse("account address missing or mismatched".into())); }
        let event_type=event.get("type").and_then(Value::as_str).unwrap_or("");
        if event_type!="channel_data"&&event_type!="subscribed" { return Ok(()); }
        let channel=event.get("channel").and_then(Value::as_str).unwrap_or("");
        let contents=event.get("contents").ok_or_else(||AuthError::Parse("channel_data has no contents".into()))?;
        match channel {
            "positions"=>{
                // Arcus position frames carry a positions map keyed by market id;
                // both the initial snapshot and incremental updates use that shape.
                let row=contents.get("positions").and_then(Value::as_object)
                    .and_then(|rows|rows.get(&self.config.market_id.to_string()))
                    .or_else(||{
                        let market_id=contents.get("marketId").and_then(integer_value);
                        (market_id==Some(self.config.market_id)).then_some(contents)
                    });
                let Some(row)=row else{return Ok(())};
                let size=row.get("size").or_else(||row.get("netSize")).and_then(decimal_value).ok_or_else(||AuthError::Parse("position map row has no signed size".into()))?;
                let entry=row.get("averageEntryPrice").or_else(||row.get("entryPrice")).and_then(decimal_value).unwrap_or(Decimal::ZERO);
                let(units_verified,_)=position_units_with_market_step(row,size,entry,self.config.step_size);
                self.ledger.confirm_position(size,entry);
                if let Some(snapshot)=self.snapshot.as_mut(){snapshot.net_position=size;snapshot.average_entry_price=entry;snapshot.position_units_verified=units_verified;}
                // A partial position frame is not a complete orders/fills/account
                // reconciliation; keep the final order-send boundary fail-closed.
                self.snapshot_at=None;
            },
            "orders"=>{
                let market=event.get("market").and_then(Value::as_str).unwrap_or("");
                if !market.is_empty()&&!market.eq_ignore_ascii_case(&self.config.market){return Ok(())}
                let mut rows=Vec::new();
                let snapshot_arrays=["openOrders","recentClosedOrders","orders"];
                let has_snapshot_array=snapshot_arrays.iter().any(|key|contents.get(*key).and_then(Value::as_array).is_some());
                if let Some(array)=contents.as_array(){rows.extend(array.iter());}
                else{for key in snapshot_arrays{if let Some(array)=contents.get(key).and_then(Value::as_array){rows.extend(array.iter());}}}
                if rows.is_empty()&&!has_snapshot_array&&!contents.is_array(){rows.push(contents);}
                for row in rows {
                    if row.get("marketId").and_then(integer_value).is_some_and(|id|id!=self.config.market_id){continue}
                    let id=row.get("clientId").and_then(text_value).or_else(||row.get("orderId").and_then(text_value));
                    let Some(id)=id else{if event_type=="subscribed"{continue}else{return Err(AuthError::Parse("order event lacks stable id".into()))}};
                    let status=row.get("status").or_else(||row.get("state")).and_then(Value::as_str).ok_or_else(||AuthError::Parse("order event lacks status/state".into()))?;
                    let Some(client)=self.ledger.exposures().find(|o|o.client_id==id||o.order_id.as_deref()==Some(id.as_str())).map(|o|o.client_id.clone()) else {
                        if event_type=="subscribed"{continue}
                        return Err(AuthError::Parse("order event is not linked to an intent".into()))
                    };
                    self.ledger.order_event(&client,status,None).map_err(|e|AuthError::Parse(e.to_string()))?;
                }
                self.snapshot_at=None;
            },
            "userFills"=>{
                let market=event.get("market").and_then(Value::as_str).unwrap_or("");
                if !market.is_empty()&&!market.eq_ignore_ascii_case(&self.config.market){return Ok(())}
                let rows=contents.as_array().or_else(||contents.get("fills").and_then(Value::as_array));
                let rows=rows.map(|v|v.iter().collect::<Vec<_>>()).unwrap_or_else(||vec![contents]);
                for row in rows {
                    if row.get("marketId").and_then(integer_value).is_some_and(|id|id!=self.config.market_id){continue}
                    let fill=parse_fill(row)?;
                    if self.ledger.has_seen_trade(&fill.trade_id){continue}
                    let order_ref=self.ledger.exposures().find(|o|o.client_id==fill.order_ref||o.order_id.as_deref()==Some(fill.order_ref.as_str())).map(|o|o.client_id.clone());
                    let Some(order_ref)=order_ref else {
                        // The subscribed message is a recent-fill snapshot and can
                        // contain historical orders outside this process. REST
                        // position reconciliation already accounts for them.
                        if event_type=="subscribed"{self.ledger.mark_trade_seen(fill.trade_id);continue}
                        return Err(AuthError::Parse("live fill is not linked to a reconciled order".into()))
                    };
                    let fee_paid=fill.fee_paid.ok_or_else(||AuthError::Parse("actual fill fee missing".into()))?;
                    let newly_applied=self.ledger.apply_fill(PaperFill{order_ref,trade_id:fill.trade_id,quantity:fill.quantity,price:fill.price,fee_paid,closed_pnl:fill.closed_pnl,is_buy:fill.is_buy}).map_err(|e|AuthError::Parse(e.to_string()))?;
                    if newly_applied{self.snapshot_at=None;}
                }
            },
            _=>return Err(AuthError::Parse("unexpected account channel".into())),
        }
        Ok(())
    }

    /// ALO place. A network/5xx ambiguity marks the intent UNKNOWN; callers must reconcile, never retry blindly.
    pub async fn place_order(&mut self,request:OrderRequest,risk:ActualRiskInput)->Result<SubmissionReceipt,AuthError>{
        self.require_fresh_snapshot()?;
        if !self.snapshot.as_ref().is_some_and(|s|s.position_units_verified){
            let position=self.ledger.net_position().ok_or(AuthError::Risk(SendBlock::ReconciliationUnknown))?;
            let exits_position=request.reduce_only&&!position.is_zero()&&(position>Decimal::ZERO)!=request.is_buy&&request.quantity<=position.abs()&&self.config.step_size>Decimal::ZERO&&(request.quantity/self.config.step_size).fract()==Decimal::ZERO;
            if !exits_position{return Err(AuthError::Parse("UNIT_MISMATCH: position quantity cannot be verified for this order".into()))}
        }
        let daily=if request.reduce_only { risk.daily_cash_pnl.unwrap_or(Decimal::ZERO) } else { risk.daily_cash_pnl.ok_or(AuthError::Risk(SendBlock::ReconciliationUnknown))? };
        if !risk.pnl_is_authoritative&&!request.reduce_only{return Err(AuthError::Risk(SendBlock::ReconciliationUnknown));}
        let limits=self.current_limits();
        admit_order_for(&limits,&self.ledger,request.is_buy,request.reduce_only,request.price,request.quantity,request.expected_net_bps,daily,request.purpose).map_err(AuthError::Risk)?;
        if request.client_id.is_empty(){return Err(AuthError::Config("client ID required for order correlation".into()));}
        if request.quantity>self.config.max_order_size { return Err(AuthError::Risk(SendBlock::QuoteLimit)); }
        self.ensure_server_time().await?;let ts=self.signed_now_ns();
        let tif=if request.reduce_only{2}else{3};
        let payload=PlacePayload{address:self.config.address.clone(),account_index:self.config.account_index,client_id:Some(request.client_id.clone()),timestamp_ns:ts,good_til_time_micros:request.good_til_time_micros,market_id:self.config.market_id,price:request.price,quantity:request.quantity,tick_size:self.config.tick_size,step_size:self.config.step_size,side:u8::from(!request.is_buy),tif,reduce_only:request.reduce_only};
        let signed=self.signer.sign_place(&payload).map_err(|e|AuthError::Config(e.to_string()))?;
        let mut body=payload.request_payload().map_err(|e|AuthError::Config(e.to_string()))?;
        body["timestamp"]=json!(ts);body["clientTime"]=json!(ts.to_string());
        self.ledger.register_intent(request.client_id.clone(),if request.is_buy{request.quantity}else{-request.quantity});
        let response=self.signed_post("/v1/placeOrder","placeOrder",body,&signed).await;
        match response {
            Ok(response)=>self.finish_submission(response,&request.client_id,OrderPhase::Acknowledged),
            Err(error)=>{self.record_place_error(&request.client_id,&error);Err(error)}
        }
    }

    pub async fn modify_order(&mut self,request:OrderRequest,risk:ActualRiskInput)->Result<SubmissionReceipt,AuthError>{
        self.require_fresh_snapshot()?;
        if !self.snapshot.as_ref().is_some_and(|s|s.position_units_verified){return Err(AuthError::Parse("UNIT_MISMATCH: non-flat position size/price/notional units are not mutually consistent".into()))}
        let daily=if request.reduce_only { risk.daily_cash_pnl.unwrap_or(Decimal::ZERO) } else { risk.daily_cash_pnl.ok_or(AuthError::Risk(SendBlock::ReconciliationUnknown))? };
        if !risk.pnl_is_authoritative&&!request.reduce_only{return Err(AuthError::Risk(SendBlock::ReconciliationUnknown));}
        let limits=self.current_limits();
        admit_order_replacing(&limits,&self.ledger,request.is_buy,request.reduce_only,request.price,request.quantity,request.expected_net_bps,daily,request.purpose,Some(&request.client_id)).map_err(AuthError::Risk)?;
        let prior=self.ledger.exposures().find(|o|o.client_id==request.client_id).ok_or_else(||AuthError::Parse("cannot modify an unreconciled order".into()))?;
        if !matches!(prior.phase,OrderPhase::Open|OrderPhase::PartiallyFilled){return Err(AuthError::Parse(format!("cannot modify order in {:?} phase; require reconciled OPEN/PARTIALLY_FILLED",prior.phase)))}
        let remaining=(request.quantity-prior.filled).max(Decimal::ZERO);
        self.ensure_server_time().await?;let ts=self.signed_now_ns();
        let tif=if request.reduce_only{2}else{3};
        let payload=ModifyPayload{address:self.config.address.clone(),account_index:self.config.account_index,client_id:Some(request.client_id.clone()),order_id:None,timestamp_ns:ts,good_til_time_micros:request.good_til_time_micros,market_id:self.config.market_id,price:request.price,quantity:request.quantity,tick_size:self.config.tick_size,step_size:self.config.step_size,side:u8::from(!request.is_buy),tif,reduce_only:request.reduce_only};
        let signed=self.signer.sign_modify(&payload).map_err(|e|AuthError::Config(e.to_string()))?;
        let mut body=payload.request_payload().map_err(|e|AuthError::Config(e.to_string()))?;body["timestamp"]=json!(ts);body["clientTime"]=json!(ts.to_string());
        self.ledger.begin_modify(&request.client_id,remaining).map_err(|e|AuthError::Parse(e.to_string()))?;
        match self.signed_post("/v1/modifyOrder","modifyOrder",body,&signed).await {
            Ok(response)=>{self.ledger.order_event(&request.client_id,"PENDING_MODIFY",Some(remaining)).map_err(|e|AuthError::Parse(e.to_string()))?;self.finish_submission(response,&request.client_id,OrderPhase::PendingModify)},
            Err(error)=>{self.record_modify_error(&request.client_id,&error);Err(error)}
        }
    }

    pub async fn cancel_order(&mut self,order_ref:&str)->Result<SubmissionReceipt,AuthError>{
        // A cancel only removes possible exposure. During a REST outage the
        // known owned order must remain cancelable without a fresh snapshot.
        if !self.config.risk_limits.live_authorized{return Err(AuthError::Risk(SendBlock::AuthorizationMissing));}
        let order=self.ledger.exposures().find(|o|o.client_id==order_ref||o.order_id.as_deref()==Some(order_ref)).ok_or_else(||AuthError::Parse("cannot cancel an unreconciled order".into()))?;
        let client_id=order.client_id.clone();
        let order_id=order.order_id.clone().filter(|id|!id.trim().is_empty());
        self.ensure_server_time().await?;let ts=self.signed_now_ns();
        let payload=CancelPayload{address:self.config.address.clone(),account_index:self.config.account_index,client_id:if order_id.is_none(){Some(client_id.clone())}else{None},order_id,timestamp_ns:ts,market_id:self.config.market_id};
        let signed=self.signer.sign_cancel(&payload).map_err(|e|AuthError::Config(e.to_string()))?;
        let mut body=json!({"address":self.config.address.to_lowercase(),"accountIndex":self.config.account_index,"marketId":self.config.market_id,"timestamp":ts});
        if let Some(c)=&payload.client_id{body["clientId"]=json!(c)}else if let Some(o)=&payload.order_id{body["orderId"]=json!(o)}
        match self.signed_post("/v1/cancelOrder","cancelOrder",body,&signed).await {
            Ok(response)=>{self.ledger.order_event(&client_id,"PENDING_CANCEL",None).map_err(|e|AuthError::Parse(e.to_string()))?;self.finish_submission(response,&client_id,OrderPhase::PendingCancel)},
            Err(error)=>{self.record_cancel_error(&client_id);Err(error)}
        }
    }

    /// Arm/refresh Arcus' cancel-all dead man's switch. The caller must do this
    /// before any quote and refresh it before its 5s–5min deadline.
    pub async fn arm_deadman(&mut self,deadline_micros:u64)->Result<Value,AuthError>{
        self.require_fresh_snapshot()?;
        let response=self.send_deadman(deadline_micros).await?;
        self.deadman_armed=true;
        Ok(response)
    }
    /// Refresh an already armed account-level cancel deadline even when REST
    /// reconciliation is temporarily stale. Order placement still requires a
    /// fresh account snapshot; preserving the cancel deadline is independent.
    pub async fn refresh_deadman(&mut self,deadline_micros:u64)->Result<Value,AuthError>{
        if !self.deadman_armed||!self.config.risk_limits.live_authorized{return Err(AuthError::Risk(SendBlock::AuthorizationMissing));}
        self.send_deadman(deadline_micros).await
    }
    /// Remove the scheduled cancel only after the caller has authoritatively
    /// confirmed that this account has no open orders left to cancel.
    pub async fn clear_deadman(&mut self)->Result<Value,AuthError>{
        if !self.deadman_armed||!self.config.risk_limits.live_authorized{return Err(AuthError::Risk(SendBlock::AuthorizationMissing));}
        self.ensure_server_time().await?;
        let ts=self.signed_now_ns();
        let payload=json!({"address":self.config.address.to_lowercase(),"accountIndex":self.config.account_index,"marketId":self.config.market_id});
        let signed=self.signer.sign_legacy_action("scheduleCancel",ts,&payload).map_err(|e|AuthError::Config(e.to_string()))?;
        let response=self.signed_post("/v1/scheduleCancel","scheduleCancel",payload,&signed).await?;
        self.deadman_armed=false;
        Ok(response.body)
    }
    async fn send_deadman(&mut self,deadline_micros:u64)->Result<Value,AuthError>{
        self.ensure_server_time().await?;
        let now_micros=self.signed_now_ns()/1_000;
        if deadline_micros<now_micros.saturating_add(5_000_000)||deadline_micros>now_micros.saturating_add(300_000_000){return Err(AuthError::Config("deadman deadline must be 5 seconds to 5 minutes ahead".into()));}
        let ts=self.signed_now_ns();
        let payload=json!({"address":self.config.address.to_lowercase(),"accountIndex":self.config.account_index,"marketId":self.config.market_id,"time":deadline_micros});
        let signed=self.signer.sign_legacy_action("scheduleCancel",ts,&payload).map_err(|e|AuthError::Config(e.to_string()))?;
        self.signed_post("/v1/scheduleCancel","scheduleCancel",payload,&signed).await.map(|r|r.body)
    }

    fn current_limits(&self)->RiskLimits { let mut limits=self.config.risk_limits.clone();limits.account_fees_confirmed=self.account_fees.as_ref().is_some_and(|(fee,at)|at.elapsed()<=Duration::from_secs(60)&&fee.account_address.eq_ignore_ascii_case(&self.config.address)&&fee.account_index==self.config.account_index&&fee.market_id==self.config.market_id);limits.probe_costs_budgeted|=limits.account_fees_confirmed;limits.reconciled=self.snapshot.is_some()&&self.snapshot_at.is_some_and(|t|t.elapsed()<=Duration::from_secs(6));limits }
    fn require_fresh_snapshot(&self)->Result<(),AuthError>{if !self.current_limits().reconciled||!self.config.risk_limits.live_authorized{return Err(AuthError::Risk(if !self.config.risk_limits.live_authorized{SendBlock::AuthorizationMissing}else{SendBlock::ReconciliationUnknown}));} Ok(())}
    async fn get(&self,path:&str,query:Vec<(String,String)>)->Result<Value,AuthError>{
        let response=self.http.execute(HttpRequest{method:"GET".into(),path:path.into(),query,headers:vec![],body:None}).await.map_err(AuthError::Transport)?;
        if !(200..300).contains(&response.status){return Err(AuthError::Http{status:response.status,body:response.body.to_string()});}
        Ok(response.body)
    }
    async fn signed_post(&self,path:&str,method:&str,body:Value,signed:&crate::SignedEnvelope)->Result<HttpResponse,AuthError>{
        if let Some(ws)=&self.ws_rpc {
            let mut payload=body.clone();payload.as_object_mut().map(|map|map.remove("timestamp"));
            let response=ws.post(method,payload,signed).await.map_err(AuthError::Transport)?;
            let status=response.get("status").and_then(Value::as_u64).ok_or_else(||AuthError::Parse("WS RPC response has no numeric status".into()))? as u16;
            if (200..300).contains(&status){return Ok(HttpResponse{status,body:response})}
            if status>=500{return Err(AuthError::Transport(format!("ambiguous WS RPC {status}: {response}")))}
            return Err(AuthError::Http{status,body:response.to_string()});
        }
        let request=HttpRequest{method:"POST".into(),path:path.into(),query:vec![("address".into(),self.config.address.to_lowercase())],headers:vec![("X-API-Key".into(),signed.api_key.clone()),("X-Timestamp".into(),signed.timestamp_ns.clone()),("X-Signature".into(),signed.signature.clone())],body:Some(body)};
        let response=self.http.execute(request).await.map_err(AuthError::Transport)?;
        if (200..300).contains(&response.status){Ok(response)} else if response.status>=500 {Err(AuthError::Transport(format!("ambiguous HTTP {}: {}",response.status,response.body)))} else {Err(AuthError::Http{status:response.status,body:response.body.to_string()})}
    }
    fn record_place_error(&mut self,client_id:&str,error:&AuthError){
        self.snapshot_at=None;
        match error { AuthError::Http{status,..} if *status<500=>{let _=self.ledger.order_event(client_id,"REJECTED",None);}, _=>{let _=self.ledger.mark_unknown(client_id);} }
    }
    fn record_modify_error(&mut self,client_id:&str,error:&AuthError){
        self.snapshot_at=None;
        match error {
            AuthError::Http{status,..} if *status<500=>{let _=self.ledger.restore_after_modify_rejection(client_id);},
            _=>{let _=self.ledger.mark_unknown(client_id);}
        }
    }
    fn record_cancel_error(&mut self,client_id:&str){self.snapshot_at=None;let _=self.ledger.mark_unknown(client_id);}
    fn finish_submission(&mut self,response:HttpResponse,client_id:&str,pending:OrderPhase)->Result<SubmissionReceipt,AuthError>{
        self.snapshot_at=None;
        let result=response.body.get("result").unwrap_or(&response.body);
        let order_id=result.get("orderId").and_then(text_value);
        let status=result.get("status").and_then(Value::as_str).unwrap_or("ACK");
        self.ledger.acknowledge(client_id,order_id.clone()).map_err(|e|AuthError::Parse(e.to_string()))?;
        let phase=match status.to_ascii_uppercase().as_str(){"OPEN"|"RESTING"=>{self.ledger.order_event(client_id,"OPEN",None).ok();OrderPhase::Open},"FILLED"=>{self.ledger.order_event(client_id,"FILLED",None).ok();OrderPhase::Filled},"CANCELED"|"CANCELLED"=>{self.ledger.order_event(client_id,"CANCELED",None).ok();OrderPhase::Canceled},"REJECTED"=>{self.ledger.order_event(client_id,"REJECTED",None).ok();OrderPhase::Rejected},"CANCEL_ACKNOWLEDGED"=>{self.ledger.order_event(client_id,"PENDING_CANCEL",None).ok();OrderPhase::PendingCancel},_=>{match pending{OrderPhase::PendingModify=>{self.ledger.order_event(client_id,"PENDING_MODIFY",None).ok();},OrderPhase::PendingCancel=>{self.ledger.order_event(client_id,"PENDING_CANCEL",None).ok();},_=>{}}pending}};
        Ok(SubmissionReceipt{http_status:response.status,client_id:client_id.into(),order_id,phase,body:response.body})
    }
}

pub fn parse_account_snapshot(market_id:u64,positions:&Value,orders:&Value,fills:&Value)->Result<AccountSnapshot,AuthError>{
    parse_account_snapshot_with_account(market_id,&Value::Null,positions,orders,fills)
}

pub fn parse_account_snapshot_with_account(market_id:u64,account:&Value,positions:&Value,orders:&Value,fills:&Value)->Result<AccountSnapshot,AuthError>{
    let map=positions.get("positions").and_then(Value::as_object).ok_or_else(||AuthError::Parse("positions response missing positions object".into()))?;
    let (net_position,average_entry_price,position_units_verified,position_units_diagnostic)=if let Some(row)=map.get(&market_id.to_string()) {
        let size=row.get("size").and_then(decimal_value).ok_or_else(||AuthError::Parse("position has no signed size".into()))?;
        let entry=row.get("averageEntryPrice").or_else(||row.get("entryPrice")).and_then(decimal_value).unwrap_or(Decimal::ZERO);
        let diagnostic=position_units_diagnostic(row,size,entry);
        (size,entry,diagnostic.is_none(),diagnostic)
    } else {(Decimal::ZERO,Decimal::ZERO,true,None)};
    let order_rows=orders.get("orders").and_then(Value::as_array).ok_or_else(||AuthError::Parse("openOrders response missing orders array".into()))?;
    let mut open_orders=Vec::new();let mut non_owned_open_order_count=0u64;
    for row in order_rows {
        let client_id=row.get("clientId").and_then(text_value);
        if !client_id.as_deref().is_some_and(|id|id.starts_with("arcus-mm-")||id.starts_with("arcus-exit-")){non_owned_open_order_count+=1;}
        if row.get("marketId").and_then(Value::as_u64).is_some_and(|id|id!=market_id){continue}
        let order_id=row.get("orderId").and_then(text_value).unwrap_or_default();
        if order_id.is_empty(){return Err(AuthError::Parse("open order missing orderId".into()))}
        let side=row.get("side").or_else(||row.get("orderSide")).and_then(Value::as_str).unwrap_or("");
        let sign=match side{"BUY"=>Decimal::ONE,"SELL"=>-Decimal::ONE,_=>return Err(AuthError::Parse("open order has unknown side".into()))};
        let qty=row.get("remainingSize").and_then(decimal_value).or_else(||row.get("remainingQuantity").and_then(decimal_value)).or_else(||row.get("quantity").and_then(decimal_value)).ok_or_else(||AuthError::Parse("open order missing remaining quantity".into()))?;
        open_orders.push(AccountOrder{order_id,client_id,signed_remaining:sign*qty.abs()});
    }
    let fill_rows=fills.get("fills").and_then(Value::as_array).ok_or_else(||AuthError::Parse("fills response missing fills array".into()))?;
    let mut recent_fills=Vec::new();for row in fill_rows {if row.get("marketId").and_then(integer_value).is_some_and(|id|id!=market_id){continue}recent_fills.push(parse_fill(row)?);}
    let account=account.get("account").unwrap_or(account);
    let account_equity=account.get("equity").and_then(decimal_value);
    let net_deposits=account.get("netDeposits").and_then(decimal_value);
    Ok(AccountSnapshot{net_position,average_entry_price,open_orders,non_owned_open_order_count,recent_fills,account_equity,net_deposits,position_units_verified,position_units_diagnostic})
}

fn position_units_diagnostic(row:&Value,size:Decimal,entry:Decimal)->Option<String>{
    if size.is_zero(){return None}
    let (Some(mark),Some(notional))=(row.get("markPrice").and_then(decimal_value),row.get("notional").and_then(decimal_value))else{return Some("markPrice or notional is missing/invalid".into())};
    if mark<=Decimal::ZERO||notional.is_zero(){return Some(format!("non-positive mark/notional: mark={mark}, notional={notional}"))}
    let expected=size.abs()*mark;let observed=notional.abs();
    let tolerance=(observed.abs()*Decimal::new(1,4)).max(Decimal::new(1,2));
    if (expected-observed).abs()>tolerance{return Some(format!("mark/notional mismatch: size={size}, mark={mark}, notional={notional}, size_times_mark={expected}, tolerance={tolerance}"))}
    if entry>Decimal::ZERO {
        let low=mark/Decimal::from(10);let high=mark*Decimal::from(10);
        if entry<low||entry>high{return Some(format!("entry is outside 0.1x..10x mark: entry={entry}, mark={mark}"))}
    }
    None
}
fn position_units_with_market_step(row:&Value,size:Decimal,entry:Decimal,step:Decimal)->(bool,Option<String>){
    let diagnostic=position_units_diagnostic(row,size,entry);
    if diagnostic.is_none(){return (true,None)}
    let mark_missing=row.get("markPrice").and_then(decimal_value).is_none();
    let notional_missing=row.get("notional").and_then(decimal_value).is_none();
    if size.is_zero(){return (true,None)}
    if (mark_missing||notional_missing)&&step>Decimal::ZERO&&entry>Decimal::ZERO&&(size.abs()/step).fract()==Decimal::ZERO{
        return (true,Some(format!("Arcus omitted markPrice/notional; signed size {size} is an exact multiple of market step {step}, positive entry price is {entry}")))
    }
    (false,diagnostic)
}

fn parse_fill(row:&Value)->Result<AccountFill,AuthError>{
    let trade_id=row.get("tradeId").or_else(||row.get("id")).and_then(text_value).ok_or_else(||AuthError::Parse("fill missing tradeId".into()))?;
    let order_ref=row.get("clientId").or_else(||row.get("orderId")).and_then(text_value).ok_or_else(||AuthError::Parse("fill missing order/client id".into()))?;
    let side=row.get("side").or_else(||row.get("orderSide")).and_then(Value::as_str).unwrap_or("");
    let is_buy=match side{"BUY"=>true,"SELL"=>false,_=>return Err(AuthError::Parse("fill has unknown side".into()))};
    let quantity=row.get("size").or_else(||row.get("quantity")).and_then(decimal_value).ok_or_else(||AuthError::Parse("fill missing size".into()))?;
    let price=row.get("price").and_then(decimal_value).ok_or_else(||AuthError::Parse("fill missing price".into()))?;
    let fee_paid=row.get("feePaid").or_else(||row.get("fee")).and_then(decimal_value);
    let closed_pnl=row.get("closedPnl").or_else(||row.get("closed_pnl")).and_then(decimal_value);
    Ok(AccountFill{trade_id,order_ref,is_buy,quantity,price,fee_paid,closed_pnl,timestamp_micros:row.get("createdAt").or_else(||row.get("timestamp")).and_then(Value::as_u64)})
}
fn decimal_value(value:&Value)->Option<Decimal>{value.as_str().and_then(|s|Decimal::from_str(s).ok()).or_else(||value.as_number().and_then(|n|Decimal::from_str(&n.to_string()).ok()))}
fn integer_value(value:&Value)->Option<u64>{value.as_u64().or_else(||value.as_str().and_then(|s|s.parse().ok()))}
fn signed_integer_value(value:Option<&Value>)->Option<i64>{value.and_then(|v|v.as_i64().or_else(||v.as_str().and_then(|s|s.parse().ok())))}
fn text_value(value:&Value)->Option<String>{value.as_str().map(str::to_owned).or_else(||value.as_number().map(ToString::to_string))}
fn normalize_hex(value:&str)->String{value.strip_prefix("0x").or_else(||value.strip_prefix("0X")).unwrap_or(value).to_ascii_lowercase()}
fn url_path_segment(value:&str)->String{let mut out=String::new();for b in value.bytes(){if b.is_ascii_alphanumeric()||matches!(b,b'-'|b'_'|b'.'|b'~'){out.push(b as char)}else{out.push_str(&format!("%{b:02X}"))}}out}
fn dec_env(name:&str)->Result<Decimal,AuthError>{Decimal::from_str(&std::env::var(name).map_err(|_|AuthError::Config(format!("missing {name}")))?).map_err(|_|AuthError::Config(format!("invalid {name}")))}
fn optional_dec_env(name:&str)->Result<Option<Decimal>,AuthError>{match std::env::var(name){Ok(v)=>Decimal::from_str(&v).map(Some).map_err(|_|AuthError::Config(format!("invalid {name}"))),Err(std::env::VarError::NotPresent)=>Ok(None),Err(e)=>Err(AuthError::Config(format!("{name}: {e}")))}}
fn optional_u64_env(name:&str)->Result<Option<u64>,AuthError>{match std::env::var(name){Ok(v)=>v.parse().map(Some).map_err(|_|AuthError::Config(format!("invalid {name}"))),Err(std::env::VarError::NotPresent)=>Ok(None),Err(e)=>Err(AuthError::Config(format!("{name}: {e}")))}}
fn now_ns()->u64{SystemTime::now().duration_since(UNIX_EPOCH).ok().and_then(|d|u64::try_from(d.as_nanos()).ok()).unwrap_or(0)}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn missing_position_mark_fields_use_exact_market_step_fallback_only(){
        let row=json!({"size":"-0.139636","averageEntryPrice":"89.518"});
        let (verified,note)=position_units_with_market_step(&row,Decimal::new(-139636,6),Decimal::new(89518,3),Decimal::new(1,6));
        assert!(verified);assert!(note.is_some());
        let off_step=json!({"size":"-0.1396365","averageEntryPrice":"89.518"});
        let (verified,_)=position_units_with_market_step(&off_step,Decimal::new(-1396365,7),Decimal::new(89518,3),Decimal::new(1,6));
        assert!(!verified);
    }
    use std::sync::{Arc,Mutex};

    #[derive(Clone)] struct MockHttp { requests:Arc<Mutex<Vec<HttpRequest>>>, stats:Value }
    #[async_trait] impl ArcusHttp for MockHttp {
        async fn execute(&self,request:HttpRequest)->Result<HttpResponse,String>{
            let path=request.path.clone();self.requests.lock().unwrap().push(request);
            let body=match path.as_str(){
                "/v1/time"=>json!({"timeNs":now_ns().to_string()}),
                "/v1/apiKeys"=>json!({"apiKeys":[]}),
                "/v1/account"=>json!({"equity":"10000","netDeposits":"9000"}),
                "/v1/positions"=>json!({"positions":{}}),
                "/v1/openOrders"=>json!({"orders":[]}),
                "/v1/fills"=>json!({"fills":[]}),
                "/v1/account/stats"=>self.stats.clone(),
                "/v1/placeOrder"=>json!({"orderId":"server-1","clientId":"client-1","status":"ACK"}),
                "/v1/modifyOrder"=>json!({"orderId":"server-1","clientId":"client-1","status":"ACK"}),
                "/v1/cancelOrder"=>json!({"orderId":"server-1","clientId":"client-1","status":"CANCEL_ACKNOWLEDGED"}),
                _=>return Err(format!("unexpected mock path {path}")),
            };
            Ok(HttpResponse{status:if path=="/v1/placeOrder"||path=="/v1/modifyOrder"||path=="/v1/cancelOrder"{202}else{200},body})
        }
    }
    #[derive(Clone)] struct MockWs{requests:Arc<Mutex<Vec<(String,Value,crate::SignedEnvelope)>>>}
    #[async_trait] impl ArcusWsTransport for MockWs{
        async fn post(&self,method:&str,payload:Value,signed:&crate::SignedEnvelope)->Result<Value,String>{self.requests.lock().unwrap().push((method.into(),payload,signed.clone()));Ok(json!({"method":method,"id":1,"status":202,"result":{"orderId":"ws-order-1","status":"ACK"}}))}
        async fn subscribe(&self,_channel:&str,_id:&str,_extra:Value)->Result<(),String>{Ok(())}
        fn events(&self)->BoxStream<'static,Value>{Box::pin(futures::stream::empty())}
    }
    struct ApiKeyHttp{key:String}
    #[async_trait] impl ArcusHttp for ApiKeyHttp{
        async fn execute(&self,request:HttpRequest)->Result<HttpResponse,String>{
            if request.path!="/v1/apiKeys"{return Err(format!("unexpected API key preflight path {}",request.path))}
            Ok(HttpResponse{status:200,body:json!({"apiKeys":[{"apiKey":self.key,"address":"0xabcdefabcdefabcdefabcdefabcdefabcdefabcd","accountIndex":0,"allSubaccounts":false,"status":"ACTIVE","validUntil":0}]})})
        }
    }
    struct RejectingOrderHttp;
    #[async_trait] impl ArcusHttp for RejectingOrderHttp{
        async fn execute(&self,request:HttpRequest)->Result<HttpResponse,String>{
            let (status,body)=match request.path.as_str(){
                "/v1/time"=>(200,json!({"timeNs":now_ns().to_string()})),
                "/v1/account"=>(200,json!({"equity":"10000","netDeposits":"9000"})),
                "/v1/positions"=>(200,json!({"positions":{}})),
                "/v1/openOrders"=>(200,json!({"orders":[{"orderId":9007199254740993u64,"clientId":"client-1","marketId":1,"side":"BUY","remainingSize":"0.0001"}]})),
                "/v1/fills"=>(200,json!({"fills":[]})),
                "/v1/account/stats"=>(200,json!({"tradingFeeTier":{"makerFeePpm":0,"takerFeePpm":225}})),
                "/v1/modifyOrder"|"/v1/cancelOrder"=>(429,json!({"error":"rate limited","retryAfterMs":1000})),
                _=>return Err(format!("unexpected rejecting test path {}",request.path)),
            };
            Ok(HttpResponse{status,body})
        }
    }
    struct TerminalOrderHttp{requests:Arc<Mutex<Vec<String>>>}
    #[async_trait] impl ArcusHttp for TerminalOrderHttp{
        async fn execute(&self,request:HttpRequest)->Result<HttpResponse,String>{
            self.requests.lock().unwrap().push(request.path.clone());
            let body=match request.path.as_str(){
                "/v1/time"=>json!({"timeNs":now_ns().to_string()}),
                "/v1/account"=>json!({"equity":"10000","netDeposits":"9000"}),
                "/v1/positions"=>json!({"positions":{}}),
                "/v1/openOrders"=>json!({"orders":[]}),
                "/v1/fills"=>json!({"fills":[]}),
                "/v1/account/stats"=>json!({"tradingFeeTier":{"makerFeePpm":0,"takerFeePpm":225}}),
                "/v1/order/server-1"=>json!({"order":{"orderId":"server-1","clientId":"client-1","status":"FILLED"}}),
                _=>return Err(format!("unexpected terminal-order test path {}",request.path)),
            };
            Ok(HttpResponse{status:200,body})
        }
    }
    fn config()->ArcusAuthConfig{ArcusAuthConfig{rest_base:"https://unit.invalid".into(),ws_url:"wss://unit.invalid/v1/ws".into(),address:"0xabcdefabcdefabcdefabcdefabcdefabcdefabcd".into(),account_index:0,market:"BTC-USD".into(),market_id:1,tick_size:Decimal::new(1,1),step_size:Decimal::new(1,8),max_order_size:Decimal::from(10),research_maker_fee_bps:Some(Decimal::ZERO),research_taker_fee_bps:Some(Decimal::new(225,2)),risk_limits:RiskLimits{max_quote_notional:Decimal::from(100),max_inventory_notional:Decimal::from(1000),max_daily_loss:Decimal::from(10),max_probe_notional:Decimal::from(25),max_probe_daily_loss:Decimal::from(5),max_exit_notional:Decimal::from(100),probe_costs_budgeted:true,account_fees_confirmed:false,reconciled:false,live_authorized:true}}}
    fn signer()->ArcusSigner{ArcusSigner::from_seed_hex(&"00".repeat(32)).unwrap()}
    fn request()->OrderRequest{OrderRequest{client_id:"client-1".into(),price:Decimal::from(83_950),quantity:Decimal::new(1,4),is_buy:true,reduce_only:false,purpose:OrderPurpose::ProfitQuote,expected_net_bps:Some(Decimal::ONE),good_til_time_micros:now_ns()/1000+35*24*60*60*1_000_000}}

    #[test] fn parser_distinguishes_authoritative_flat_from_missing_positions(){let s=parse_account_snapshot_with_account(1,&json!({"equity":"100","netDeposits":"90"}),&json!({"positions":{}}),&json!({"orders":[]}),&json!({"fills":[]})).unwrap();assert_eq!(s.net_position,Decimal::ZERO);assert!(s.position_units_verified);assert_eq!(s.account_equity,Some(Decimal::from(100)));assert_eq!(s.net_deposits,Some(Decimal::from(90)));assert!(parse_account_snapshot(1,&json!({}),&json!({"orders":[]}),&json!({"fills":[]})).is_err());}
    #[tokio::test] async fn api_key_preflight_checks_registered_key_address_and_subaccount(){
        let signer1=signer();let http=ApiKeyHttp{key:signer1.api_key()};let session=AuthArcusSession::new(config(),signer1,http).unwrap();
        session.validate_api_key_identity().await.unwrap();
        let wrong=AuthArcusSession::new(config(),signer(),ApiKeyHttp{key:"00".repeat(32)}).unwrap();
        assert!(matches!(wrong.validate_api_key_identity().await,Err(AuthError::ApiKeyAddressMismatch)));
    }
    #[tokio::test] async fn modify_and_cancel_429_keep_existing_numeric_order_exposure(){
        let mut s=AuthArcusSession::new(config(),signer(),RejectingOrderHttp).unwrap();
        let initial=s.reconcile().await.unwrap();assert_eq!(initial.open_orders[0].order_id,"9007199254740993");
        let risk=ActualRiskInput{daily_cash_pnl:Some(Decimal::ZERO),pnl_is_authoritative:true};
        let mut replacement=request();replacement.quantity=Decimal::new(2,4);
        assert!(matches!(s.modify_order(replacement,risk).await,Err(AuthError::Http{status:429,..})));
        let old=s.ledger().exposures().find(|o|o.client_id=="client-1").unwrap();
        assert_eq!(old.order_id.as_deref(),Some("9007199254740993"));assert_eq!(old.phase,OrderPhase::Open);assert_eq!(s.ledger().possible_bids(),Decimal::new(1,4));
        assert!(!s.account_is_fresh());s.reconcile().await.unwrap();
        assert!(matches!(s.cancel_order("client-1").await,Err(AuthError::Http{status:429,..})));
        let after=s.ledger().exposures().find(|o|o.client_id=="client-1").unwrap();
        assert_eq!(after.phase,OrderPhase::Unknown);assert_eq!(s.ledger().possible_bids(),Decimal::new(1,4));assert!(!s.ledger().reconciled());
    }
    #[tokio::test] async fn owned_cancel_remains_available_when_account_snapshot_is_stale(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};
        let wslog=Arc::new(Mutex::new(Vec::new()));
        let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        s.set_ws_transport(Arc::new(MockWs{requests:wslog.clone()}));
        s.reconcile().await.unwrap();
        s.ledger.register_intent("owned".into(),Decimal::new(1,4));
        s.ledger.acknowledge("owned",Some("server-owned".into())).unwrap();
        s.ledger.order_event("owned","OPEN",None).unwrap();
        s.invalidate_snapshot();
        assert!(!s.account_is_fresh());
        assert!(s.cancel_order("owned").await.is_ok());
        assert!(wslog.lock().unwrap().iter().any(|(method,_,_)|method=="cancelOrder"));
    }
    #[tokio::test] async fn reconcile_retains_terminal_order_identity_for_delayed_ws_event_and_blocks_modify(){
        let requests=Arc::new(Mutex::new(Vec::new()));
        let mut s=AuthArcusSession::new(config(),signer(),TerminalOrderHttp{requests:requests.clone()}).unwrap();
        s.reconcile().await.unwrap();
        s.ledger.register_intent("client-1".into(),-Decimal::new(1,4));
        s.ledger.acknowledge("client-1",Some("server-1".into())).unwrap();
        s.ledger.order_event("client-1","OPEN",None).unwrap();
        s.reconcile().await.unwrap();
        let retained=s.ledger.exposures().find(|o|o.client_id=="client-1").unwrap();
        assert_eq!(retained.order_id.as_deref(),Some("server-1"));
        assert_eq!(retained.phase,OrderPhase::Filled);
        assert_eq!(s.ledger.possible_asks(),Decimal::ZERO);
        let event=json!({"type":"channel_data","channel":"orders","id":s.config.address,"accountIndex":0,"market":"BTC-USD","contents":{"orderId":"server-1","state":"FILLED"}});
        assert!(s.apply_account_event(&event).is_ok());
        s.reconcile().await.unwrap();
        let mut replacement=request();replacement.client_id="client-1".into();
        let risk=ActualRiskInput{daily_cash_pnl:Some(Decimal::ZERO),pnl_is_authoritative:true};
        assert!(matches!(s.modify_order(replacement,risk).await,Err(AuthError::Parse(message)) if message.contains("require reconciled OPEN/PARTIALLY_FILLED")));
        assert!(!requests.lock().unwrap().iter().any(|path|path=="/v1/modifyOrder"));
    }
    #[tokio::test] async fn subscribed_order_snapshot_processes_open_and_recent_closed_arrays(){
        let requests=Arc::new(Mutex::new(Vec::new()));
        let mut s=AuthArcusSession::new(config(),signer(),TerminalOrderHttp{requests}).unwrap();
        s.reconcile().await.unwrap();
        s.ledger.register_intent("client-1".into(),-Decimal::new(1,4));
        s.ledger.acknowledge("client-1",Some("server-1".into())).unwrap();
        s.ledger.order_event("client-1","OPEN",None).unwrap();
        s.reconcile().await.unwrap();
        let event=json!({"type":"subscribed","channel":"orders","id":s.config.address,"accountIndex":0,"market":"BTC-USD","contents":{"isSnapshot":true,"openOrders":[],"recentClosedOrders":[{"orderId":"server-1","state":"FILLED","filledSize":"0.0001"}]}});
        assert!(s.apply_account_event(&event).is_ok());
        assert_eq!(s.ledger().exposures().find(|o|o.client_id=="client-1").unwrap().phase,OrderPhase::Filled);
    }
    #[test] fn position_unit_contract_rejects_micro_units_masquerading_as_base_size(){
        let orders=json!({"orders":[]});let fills=json!({"fills":[]});
        let normal=parse_account_snapshot(1,&json!({"positions":{"1":{"size":"1","averageEntryPrice":"97500.5","markPrice":"97500.5","notional":"97500.5"}}}),&orders,&fills).unwrap();
        assert!(normal.position_units_verified);
        let raw_units=parse_account_snapshot(1,&json!({"positions":{"1":{"size":"1000000","averageEntryPrice":"50000000000","markPrice":"97500.5","notional":"97500.5"}}}),&orders,&fills).unwrap();
        assert!(!raw_units.position_units_verified);
    }
    #[test] fn numeric_trade_and_order_ids_keep_exact_uint64_text(){
        let fill=parse_fill(&json!({"tradeId":9007199254740993u64,"orderId":9007199254740995u64,"side":"BUY","size":"0.1","price":"100","feePaid":"0","closedPnl":"-0.25"})).unwrap();
        assert_eq!(fill.trade_id,"9007199254740993");assert_eq!(fill.order_ref,"9007199254740995");
        assert_eq!(fill.closed_pnl,Some(Decimal::new(-25,2)));
    }
    #[tokio::test] async fn official_positions_map_ws_frame_updates_configured_market_only(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        s.reconcile().await.unwrap();
        let event=json!({"type":"channel_data","channel":"positions","id":s.config.address.to_lowercase(),"accountIndex":0,"market":"BTC-USD","contents":{"isSnapshot":false,"lastSequenceId":77,"positions":{"1":{"size":"-0.25","averageEntryPrice":"84000","markPrice":"83950","notional":"20987.5"}}}});
        s.apply_account_event(&event).unwrap();assert_eq!(s.ledger().net_position(),Some(Decimal::new(-25,2)));
        assert!(s.account_snapshot().unwrap().position_units_verified);
    }
    #[test] fn rest_reconciled_historical_fill_is_ignored_when_ws_replays_it(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        s.ledger.mark_trade_seen("trade-seen-in-rest".into());
        let event=json!({"type":"channel_data","channel":"userFills","id":s.config.address.to_lowercase(),"accountIndex":0,"market":"BTC-USD","contents":{"tradeId":"trade-seen-in-rest","orderId":"old-server-order","side":"BUY","size":"0.1","price":"100"}});
        assert!(s.apply_account_event(&event).is_ok());assert_eq!(s.ledger.net_position(),None);
    }
    #[tokio::test] async fn signed_place_is_mocked_and_requires_authorization(){
        let log=Arc::new(Mutex::new(Vec::new()));let http=MockHttp{requests:log.clone(),stats:json!({})};let wslog=Arc::new(Mutex::new(Vec::new()));let ws=MockWs{requests:wslog.clone()};let mut cfg=config();cfg.risk_limits.live_authorized=false;
        let mut s=AuthArcusSession::new(cfg,signer(),http).unwrap();s.set_ws_transport(Arc::new(ws));let req=request();let risk=ActualRiskInput{daily_cash_pnl:Some(Decimal::ZERO),pnl_is_authoritative:true};
        assert!(matches!(s.place_order(req.clone(),risk.clone()).await,Err(AuthError::Risk(SendBlock::AuthorizationMissing))));assert!(log.lock().unwrap().is_empty());
        s.config.risk_limits.live_authorized=true;s.reconcile().await.unwrap();
        assert!(matches!(s.place_order(req.clone(),risk.clone()).await,Err(AuthError::Risk(SendBlock::FeesUnknown))));
        assert!(log.lock().unwrap().iter().all(|r|!r.path.contains("placeOrder")));
        let fee=AccountFeeSnapshot{account_address:s.config.address.clone(),account_index:0,market_id:1,maker_fee_bps:Decimal::ZERO,taker_fee_bps:Decimal::new(225,2),observed_at_epoch_ns:now_ns(),source:"mock://account-specific-fee-snapshot".into()};
        s.set_account_fee_snapshot(fee).unwrap();let receipt=s.place_order(req,risk).await.unwrap();assert_eq!(receipt.http_status,202);assert_eq!(receipt.phase,OrderPhase::Acknowledged);
        let sent=wslog.lock().unwrap();let (method,body,signed)=sent.iter().find(|(m,_,_)|m=="placeOrder").unwrap();assert_eq!(method,"placeOrder");assert_eq!(body["timeInForce"],"ALO");assert_eq!(signed.signature.len(),128);assert_eq!(s.ledger().worst_long(),Some(Decimal::new(1,4)));
    }
    #[tokio::test] async fn reduce_only_is_ioc_and_deadman_uses_correlated_ws_rpc(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};let wslog=Arc::new(Mutex::new(Vec::new()));let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();s.set_ws_transport(Arc::new(MockWs{requests:wslog.clone()}));s.reconcile().await.unwrap();s.ledger.confirm_position(Decimal::new(-1,4),Decimal::from(83_950));
        s.set_account_fee_snapshot(AccountFeeSnapshot{account_address:s.config.address.clone(),account_index:0,market_id:1,maker_fee_bps:Decimal::ZERO,taker_fee_bps:Decimal::ONE,observed_at_epoch_ns:now_ns(),source:"mock://account-specific-fee-snapshot".into()}).unwrap();
        let armed=s.arm_deadman(now_ns()/1_000+60_000_000).await.unwrap();assert_eq!(armed["status"],202);
        let mut exit=request();exit.is_buy=true;exit.reduce_only=true;exit.purpose=OrderPurpose::ReduceOnlyExit;exit.expected_net_bps=None;let receipt=s.place_order(exit,ActualRiskInput{daily_cash_pnl:None,pnl_is_authoritative:false}).await.unwrap();assert_eq!(receipt.phase,OrderPhase::Acknowledged);
        s.ledger.order_event("client-1","OPEN",None).unwrap();assert!(!s.account_is_fresh());let ack=s.refresh_deadman(now_ns()/1_000+60_000_000).await.unwrap();assert_eq!(ack["status"],202);
        let calls=wslog.lock().unwrap();let exit=calls.iter().find(|(m,_,_)|m=="placeOrder").unwrap();assert_eq!(exit.1["timeInForce"],"IOC");assert_eq!(exit.1["reduceOnly"],true);let deadman=calls.iter().find(|(m,_,_)|m=="scheduleCancel").unwrap();assert!(deadman.1["time"].as_u64().is_some());
    }
    #[tokio::test]
    async fn clearing_deadman_omits_time_and_disarms_session(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};
        let wslog=Arc::new(Mutex::new(Vec::new()));
        let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        s.set_ws_transport(Arc::new(MockWs{requests:wslog.clone()}));
        s.reconcile().await.unwrap();
        s.arm_deadman(now_ns()/1_000+60_000_000).await.unwrap();
        assert_eq!(s.clear_deadman().await.unwrap()["status"],202);
        assert!(matches!(s.clear_deadman().await,Err(AuthError::Risk(SendBlock::AuthorizationMissing))));
        let calls=wslog.lock().unwrap();
        let schedules:Vec<_>=calls.iter().filter(|(method,_,_)|method=="scheduleCancel").collect();
        assert_eq!(schedules.len(),2);
        assert!(schedules[0].1.get("time").is_some());
        assert!(schedules[1].1.get("time").is_none());
    }
    #[tokio::test]
    async fn cancel_with_empty_server_id_falls_back_to_client_id(){
        let requests=Arc::new(Mutex::new(Vec::new()));
        let http=MockHttp{requests:requests.clone(),stats:json!({})};
        let mut session=AuthArcusSession::new(config(),signer(),http).unwrap();
        session.reconcile().await.unwrap();
        session.ledger.register_intent("client-1".into(),Decimal::new(1,4));
        session.ledger.acknowledge("client-1",Some(String::new())).unwrap();
        session.ledger.order_event("client-1","OPEN",None).unwrap();
        session.cancel_order("client-1").await.unwrap();
        let calls=requests.lock().unwrap();
        let cancel=calls.iter().find(|r|r.path=="/v1/cancelOrder").unwrap();
        assert_eq!(cancel.body.as_ref().unwrap()["clientId"],"client-1");
        assert!(cancel.body.as_ref().unwrap().get("orderId").is_none());
    }
    #[test] fn account_fee_snapshot_rejects_wrong_identity_and_public_table_source(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        let mut fee=AccountFeeSnapshot{account_address:s.config.address.clone(),account_index:0,market_id:1,maker_fee_bps:Decimal::ZERO,taker_fee_bps:Decimal::ONE,observed_at_epoch_ns:now_ns(),source:"/v1/feetiers".into()};
        assert!(s.set_account_fee_snapshot(fee.clone()).is_err());fee.source="account-api://fee-read".into();fee.account_index=1;assert!(s.set_account_fee_snapshot(fee).is_err());
    }
    #[tokio::test] async fn account_stats_fee_refresh_uses_ppm_and_preserves_maker_rebate(){
        let calls=Arc::new(Mutex::new(Vec::new()));
        let http=MockHttp{requests:calls.clone(),stats:json!({"tradingFeeTier":{"level":2,"makerFeePpm":-25,"takerFeePpm":125}})};
        let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        let fee=s.refresh_account_fee().await.unwrap().unwrap();
        assert_eq!(fee.maker_fee_bps,Decimal::new(-25,2));assert_eq!(fee.taker_fee_bps,Decimal::new(125,2));
        assert!(fee.source.contains("/v1/account/stats?include=feeTier"));
        let request=calls.lock().unwrap().first().unwrap().clone();
        assert_eq!(request.path,"/v1/account/stats");
        assert!(request.query.iter().any(|(k,v)|k=="include"&&v=="feeTier"));
    }
    #[tokio::test] async fn account_stats_missing_fee_tier_stays_unknown(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({"accountIndex":0})};
        let mut s=AuthArcusSession::new(config(),signer(),http).unwrap();
        assert!(s.refresh_account_fee().await.unwrap().is_none());assert!(s.account_fee_snapshot().is_none());
    }
    #[tokio::test] async fn confirmed_account_fee_allows_bounded_unknown_ev_probe_without_manual_fee_json(){
        let http=MockHttp{requests:Arc::new(Mutex::new(Vec::new())),stats:json!({})};
        let mut cfg=config();cfg.risk_limits.probe_costs_budgeted=false;
        let mut s=AuthArcusSession::new(cfg,signer(),http).unwrap();s.reconcile().await.unwrap();
        s.set_account_fee_snapshot(AccountFeeSnapshot{account_address:s.config.address.clone(),account_index:0,market_id:1,maker_fee_bps:Decimal::ZERO,taker_fee_bps:Decimal::ONE,observed_at_epoch_ns:now_ns(),source:"account-api://fee-read".into()}).unwrap();
        let mut req=request();req.expected_net_bps=None;req.purpose=OrderPurpose::BoundedPassiveProbe;
        let receipt=s.place_order(req,ActualRiskInput{daily_cash_pnl:Some(Decimal::ZERO),pnl_is_authoritative:true}).await.unwrap();
        assert_eq!(receipt.phase,OrderPhase::Acknowledged);
    }
}
