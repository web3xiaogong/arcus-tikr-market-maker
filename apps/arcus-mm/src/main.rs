use std::{
 collections::{HashMap,HashSet,VecDeque},
 fs::{self,File,OpenOptions},
 io::{BufRead,BufReader,BufWriter,Write},
 path::{Path,PathBuf},
 str::FromStr,
 time::{Duration,Instant,SystemTime,UNIX_EPOCH},
 sync::{Arc,Mutex},
};
use anyhow::{anyhow,Context,Result};
use clap::{Parser,Subcommand};
use futures::{SinkExt,StreamExt};
use rust_decimal::Decimal;
use serde_json::{Value,json};
use serde::{Deserialize,Serialize};
use tikr_arcus::{AccountFeeSnapshot,AdaptiveInput,AdaptiveMm,AggressorSide,ArcusAuthConfig,ArcusHttp,ArcusSigner,ArcusVenue,AuthArcusSession,BookState,BookUpdate,CostModel,DepthLevel,ExpansionWindow,FeeProvenance,HttpRequest,HttpResponse,OrderLedger,OrderPhase,OrderPurpose,PositionExitPolicy,PositionExitState,ReqwestArcusHttp,RiskLimits,RollingFeatures,ActualRiskInput,OrderRequest,ArcusWsTransport,QuoteCandidate,QuoteOpportunityModel,assess_quote_economics,allow_send,evaluate_expansion};
use tikr_core::{Asset,MarketKind,Symbol,VenueId};
use tikr_venue::Venue;
use tokio::{sync::mpsc,time::{sleep,sleep_until,Instant as TokioInstant}};
use tokio_tungstenite::{connect_async,tungstenite::Message};

const REST:&str="https://api.arcus.xyz";
const WS:&str="wss://api.arcus.xyz/v1/ws";
const EXTERNAL_WS:&str="wss://stream.binance.com:9443/ws/btcusdt@bookTicker";

#[derive(Parser)]
#[command(name="arcus-mm",about="Arcus perps market data, shadow policy, and explicitly authorized live market making")]
struct Cli { #[command(subcommand)] command:Command }
#[derive(Subcommand)]
enum Command {
 /// Record public Arcus BTC market data and an external reference feed.
 Collect { #[arg(long,default_value="BTC-USD")] market:String, #[arg(long,default_value_t=3600)] duration_secs:u64 },
 /// Fetch current public BTC market identity, fee table and top of book.
 Check { #[arg(long,default_value="BTC-USD")] market:String },
 /// Run offline risk, lifecycle, fee and expansion scenarios.
 Scenario,
 /// Show live-configuration presence without connecting or sending orders.
 Probe,
 /// Read-only authenticated identity, market metadata, position, and order preflight.
 Preflight,
 /// Reconcile persisted order intents against Arcus; retire only after an authoritative flat snapshot.
 ReconcileState,
 /// Submit bounded reduce-only IOC exits for the configured market, then reconcile.
 Flatten,
 /// Run the complete market-to-submit-to-partial-fill-to-exit pipeline against local mocks only.
 MockProbe,
 /// Evaluate frozen independent-window expansion evidence.
 Scale { #[arg(long)] evidence_file:PathBuf, #[arg(long)] current_cap:Decimal, #[arg(long)] hard_cap:Decimal, #[arg(long,default_value="10")] max_window_drawdown:Decimal },
 /// Run the continuously reconciled live account loop; omit duration for continuous operation.
 #[command(alias="controlled-run")]
 Live { #[arg(long)] duration_secs:Option<u64> },
 /// Causally process a raw market-data JSONL file using the same adaptive quote policy.
 Replay { #[arg(long)] raw_file:PathBuf, #[arg(long,default_value_t=0.0)] fill_probability:f64, #[arg(long,default_value_t=0.0)] position_btc:f64, #[arg(long,default_value="0.1")] tick_size:Decimal, #[arg(long,default_value="0.0001")] step_size:Decimal, #[arg(long,default_value="5")] min_notional:Decimal, #[arg(long,default_value="50")] quote_notional:Decimal, #[arg(long,default_value="5000")] inventory_cap_notional:Decimal },
 /// Consume live public L2 and emit shadow policy decisions without sending.
 Shadow { #[arg(long,default_value="BTC-USD")] market:String, #[arg(long,default_value_t=60)] duration_secs:u64 },
}
#[derive(Default,serde::Serialize)]
struct Stats { arcus_frames:u64,l2_snapshots:u64,l2_deltas:u64,l2_duplicates:u64,sequence_gaps:u64,trade_frames:u64,trade_rows:u64,unique_trade_ids:u64,independent_taker_sweeps:u64,external_frames:u64,arcus_disconnects:u64,reconnects:u64,normalized_books:u64,book_age_samples:u64,book_age_sum_ms:f64,book_age_max_ms:f64,last_sequence:Option<u64>,last_mid:Option<String>,started_epoch_ns:u64,ended_epoch_ns:u64,process_id:u32,run_id:String,status:String }
fn now_ns()->u64{SystemTime::now().duration_since(UNIX_EPOCH).ok().and_then(|d|u64::try_from(d.as_nanos()).ok()).unwrap_or(0)}
fn source_age_ms(source_micros:Option<u64>,received_ns:u64)->Option<u64>{source_micros.map(|source|received_ns.saturating_sub(source.saturating_mul(1_000))/1_000_000)}
fn source_age_admissible(age_ms:Option<u64>)->bool{age_ms.is_none_or(|age|age<=10_000)}
fn crossed_book(book:&BookState)->bool{book.best_bid().zip(book.best_ask()).is_some_and(|((bid,_),(ask,_))|bid>=ask)}
fn root_path()->Result<PathBuf>{
 let raw=std::env::var("CRYPTO_RESEARCH_DATA_ROOT").unwrap_or_else(|_|String::from(r"E:\CryptoResearchDataLake"));
 let p=PathBuf::from(raw);
 if !p.is_dir(){return Err(anyhow!("research root unavailable; fail-closed: {}",p.display()))}
 for folder in ["bronze","normalized","gold","health","_work"] {
  if !p.join(folder).is_dir(){return Err(anyhow!("required research root folder missing; fail-closed: {}",p.join(folder).display()))}
 }
 Ok(p)
}
fn write_json(path:&Path,value:&Value)->Result<()>{
 if let Some(parent)=path.parent(){fs::create_dir_all(parent)?}
 let mut f=BufWriter::new(File::create(path)?);serde_json::to_writer_pretty(&mut f,value)?;f.write_all(b"\n")?;f.flush()?;Ok(())
}
fn append_jsonl(writer:&mut BufWriter<File>,value:&Value)->Result<()>{
 serde_json::to_writer(&mut *writer,value)?;writer.write_all(b"\n")?;writer.flush()?;Ok(())
}
fn audit_book(book:&BookState)->Value{
 let levels=|bids:bool|book.levels(bids).into_iter().take(20).map(|(price,quantity)|json!({"price":price.to_string(),"quantity":quantity.to_string()})).collect::<Vec<_>>();
 json!({"sequence":book.last_sequence(),"bids":levels(true),"asks":levels(false)})
}
fn audit_account_contents(event:&Value)->Value{
 let Some(contents)=event.get("contents") else{return Value::Null};
 fn redact(value:&Value,depth:u8)->Value{
  if depth>=6{return Value::String("[max-depth]".into())}
  match value{
   Value::Object(map)=>Value::Object(map.iter().filter(|(key,_)|{let k=key.to_ascii_lowercase();!(["address","apikey","api_key","signature","secret","privatekey","private_key","signingseed","seed","token","mnemonic"].iter().any(|needle|k.contains(needle)))}).map(|(key,value)|(key.clone(),redact(value,depth+1))).collect()),
   Value::Array(rows)=>Value::Array(rows.iter().take(100).map(|value|redact(value,depth+1)).collect()),
   Value::String(text) if text.len()>512=>Value::String(text.chars().take(512).collect()),
   _=>value.clone(),
  }
 }
 redact(contents,0)
}
fn file_writer(path:&Path)->Result<BufWriter<File>>{
 if let Some(parent)=path.parent(){fs::create_dir_all(parent)?}
 Ok(BufWriter::new(OpenOptions::new().create(true).append(true).open(path)?))
}
async fn read_rest(client:&reqwest::Client,path:&str,folder:&Path)->Result<Value>{
 let url=format!("{REST}{path}");let received=now_ns();
 let response=client.get(&url).send().await.with_context(||format!("GET {url}"))?;
 let status=response.status();let bytes=response.bytes().await?;let body:Value=serde_json::from_slice(&bytes).with_context(||format!("invalid JSON from {url}"))?;
 let row=json!({"source":url,"received_at_epoch_ns":received,"http_status":status.as_u16(),"body":body});
 let name=path.trim_start_matches("/v1/").replace('/',"_").replace('?',"_").replace('&',"_")+".json";
 write_json(&folder.join(name),&row)?;
 if !status.is_success(){return Err(anyhow!("GET {url} returned {status}"))}
 Ok(body)
}
fn btc_symbol(market:&str)->Symbol{
 let mut parts=market.split('-');let base=parts.next().unwrap_or("BTC");let quote=parts.next().unwrap_or("USD");
 Symbol{base:Asset::new(base),quote:Asset::new(quote),venue:VenueId::new("arcus"),kind:MarketKind::Perp}
}
fn d(v:&str)->Decimal{Decimal::from_str(v).unwrap_or(Decimal::ZERO)}
fn unix_run_id()->String{format!("run_{}",now_ns())}
fn project_paths(root:&Path,run:&str)->Result<(PathBuf,PathBuf,PathBuf)>{
 let bronze=root.join("bronze").join("arcus_mm").join(run);
 let normalized=root.join("normalized").join("arcus_mm").join(run);
 let health=root.join("health").join("arcus_mm");
 fs::create_dir_all(&bronze)?;fs::create_dir_all(&normalized)?;fs::create_dir_all(&health)?;
 fs::create_dir_all(root.join("gold").join("arcus_mm").join(run))?;
 fs::create_dir_all(root.join("_work").join("arcus_mm").join(run))?;
 Ok((bronze,normalized,health))
}
async fn check_public(market:&str)->Result<Value>{
 let root=root_path()?;let run=unix_run_id();let (bronze,_,health)=project_paths(&root,&run)?;
 let c=reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?;
 let fees=read_rest(&c,"/v1/feetiers",&bronze).await?;
 let markets=read_rest(&c,"/v1/markets",&bronze).await?;
 let bbo=read_rest(&c,&format!("/v1/bbo/{market}"),&bronze).await?;
 let meta=markets.get("markets").and_then(Value::as_array).and_then(|a|a.iter().find(|m|m.get("marketDisplayName").and_then(Value::as_str)==Some(market))).cloned().ok_or_else(||anyhow!("market identity not found"))?;
 let report=json!({"status":"READ_ONLY_PUBLIC_DATA_CONFIRMED","runId":run,"market":meta,"bbo":bbo,"fees":{"source":"public /v1/feetiers table; account-specific fees are unverified","data":fees}});
 write_json(&health.join(format!("{run}_check.json")),&report)?;
 println!("{}",serde_json::to_string_pretty(&report)?);Ok(report)
}
#[derive(Debug)]
enum SessionEnd { Duration, Disconnect(String), SequenceGap{expected:u64,actual:u64}, CtrlC }
async fn external_reader(tx:mpsc::Sender<Value>,mut stop:tokio::sync::watch::Receiver<bool>,mono:Instant,is_btc_market:bool){
 if !is_btc_market{return}
 loop{
  if *stop.borrow(){return}
  match connect_async(EXTERNAL_WS).await{
   Ok((mut socket,_))=>{
    loop{tokio::select!{
     changed=stop.changed()=>{if changed.is_err()||*stop.borrow(){return}},
     item=socket.next()=>match item{
      Some(Ok(Message::Text(text)))=>{
       let raw:Value=serde_json::from_str(text.as_str()).unwrap_or(Value::Null);
       let row=json!({"source":"binance_spot_btcusdt_bookticker","received_at_epoch_ns":now_ns(),"receive_mono_ns":mono.elapsed().as_nanos().to_string(),"raw":raw});
       if tx.send(row).await.is_err(){return}
      },
      Some(Ok(Message::Close(_)))|None=>break,
      Some(Err(e))=>{let _=tx.send(json!({"source":"binance_spot_btcusdt_bookticker","stream_error":e.to_string(),"received_at_epoch_ns":now_ns()})).await;break},
      _=>{}
     }
    }}
   },
   Err(e)=>{let _=tx.send(json!({"source":"binance_spot_btcusdt_bookticker","stream_error":e.to_string(),"received_at_epoch_ns":now_ns()})).await;tokio::select!{_=sleep(Duration::from_secs(5))=>{},changed=stop.changed()=>{if changed.is_err()||*stop.borrow(){return}}}}
  }
 }
}
async fn arcus_session(market:&str,stop_at:TokioInstant,raw:&mut BufWriter<File>,norm:&mut BufWriter<File>,stats:&mut Stats,ext:&mut mpsc::Receiver<Value>,mono:Instant,health_status:&Path,seen_trades:&mut HashSet<String>,sweeps:&mut HashSet<String>,clock_offset_ns:i128)->Result<SessionEnd>{
 let (mut socket,_)=connect_async(WS).await.context("connect Arcus public WS")?;
 for sub in [
  json!({"type":"subscribe","channel":"l2OrderbookUpdates","id":market,"nLevels":20}),
  json!({"type":"subscribe","channel":"trades","id":market}),
  json!({"type":"subscribe","channel":"bbo","id":market})
 ] {socket.send(Message::Text(sub.to_string().into())).await?;}
 let mut book=BookState::default();
 loop { tokio::select!{
  _=sleep_until(stop_at)=>return Ok(SessionEnd::Duration),
  _=tokio::signal::ctrl_c()=>return Ok(SessionEnd::CtrlC),
  extrow=ext.recv()=>if let Some(row)=extrow {stats.external_frames+=1;append_jsonl(norm,&row)?;},
  item=socket.next()=>match item{
   None=>return Ok(SessionEnd::Disconnect("websocket stream ended".into())),
   Some(Err(e))=>return Ok(SessionEnd::Disconnect(e.to_string())),
   Some(Ok(Message::Text(text)))=>{
    let received=now_ns();let mono_ns=mono.elapsed().as_nanos().to_string();let value:Value=serde_json::from_str(text.as_str()).context("Arcus sent invalid JSON")?;
    stats.arcus_frames+=1;append_jsonl(raw,&json!({"source":"arcus_public_ws","received_at_epoch_ns":received,"receive_mono_ns":mono_ns,"raw":value}))?;
    if stats.arcus_frames%1000==0{write_json(health_status,&json!({"status":stats.status,"run_id":stats.run_id,"pid":stats.process_id,"market":market,"at_epoch_ns":received,"counts":{"frames":stats.arcus_frames,"l2_deltas":stats.l2_deltas,"trade_rows":stats.trade_rows,"unique_trade_ids":stats.unique_trade_ids,"independent_taker_sweeps":sweeps.len(),"sequence_gaps":stats.sequence_gaps}}))?;}
    let kind=value.get("type").and_then(Value::as_str).unwrap_or("");
    let channel=value.get("channel").and_then(Value::as_str).unwrap_or("");
    if channel=="l2OrderbookUpdates"&&(kind=="subscribed"||kind=="channel_data"){
     match book.apply(&value){
      Ok(BookUpdate::Snapshot{sequence})=>{stats.l2_snapshots+=1;stats.last_sequence=Some(sequence);stats.status="RUNNING".into();},
      Ok(BookUpdate::Delta{sequence})=>{stats.l2_deltas+=1;stats.last_sequence=Some(sequence);},
      Ok(BookUpdate::Duplicate{..})=>{stats.l2_duplicates+=1;continue},
      Err(tikr_arcus::SequenceError::Gap{expected,actual})=>{stats.sequence_gaps+=1;append_jsonl(norm,&json!({"kind":"SEQUENCE_GAP","expected":expected,"actual":actual,"received_at_epoch_ns":received,"quote_state":"PAUSED_RECONNECT_REQUIRED"}))?;return Ok(SessionEnd::SequenceGap{expected,actual})},
      Err(e)=>{append_jsonl(norm,&json!({"kind":"BOOK_INVALID","error":e.to_string(),"received_at_epoch_ns":received,"quote_state":"PAUSED"}))?;return Err(anyhow!("book state invalid: {e}"))}
     }
     let bid=book.best_bid();let ask=book.best_ask();
     let source_micros=value.get("contents").and_then(|c|c.get("timestamp")).and_then(Value::as_u64);
     let age=source_micros.map(|us|(received as i128-us as i128*1000-clock_offset_ns) as f64/1e6);
     if let Some(ms)=age{stats.book_age_samples+=1;stats.book_age_sum_ms+=ms;stats.book_age_max_ms=stats.book_age_max_ms.max(ms);}
     let mid=match (bid,ask){(Some((b,_)),Some((a,_)))=>Some((b+a)/Decimal::from(2)),_=>None};
     if let Some(m)=mid{stats.last_mid=Some(m.to_string())}
     stats.normalized_books+=1;
     append_jsonl(norm,&json!({"kind":if kind=="subscribed"{"SNAPSHOT"}else{"DELTA"},"channel":channel,"market":market,"source_timestamp_micros":source_micros,"received_at_epoch_ns":received,"source_age_ms":age,"last_sequence_id":book.last_sequence(),"global_sequence_id":value.get("contents").and_then(|c|c.get("globalSequenceId")),"best_bid":bid.map(|(p,q)|json!([p.to_string(),q.to_string()])),"best_ask":ask.map(|(p,q)|json!([p.to_string(),q.to_string()])),"mid":mid.map(|v|v.to_string())}))?;
    } else if channel=="trades" {
     stats.trade_frames+=1;
     if let Some(rows)=value.get("contents").and_then(Value::as_array){
      for t in rows {
       stats.trade_rows+=1;let id=t.get("tradeId").and_then(Value::as_str).unwrap_or_default();
       if !id.is_empty()&&seen_trades.insert(id.to_owned()){stats.unique_trade_ids+=1;}
       let taker=t.get("takerOrderId").and_then(Value::as_str).unwrap_or_default();
       if !taker.is_empty(){sweeps.insert(taker.to_owned());}
       let ts=t.get("timestamp").and_then(Value::as_u64);
       append_jsonl(norm,&json!({"kind":"PUBLIC_TRADE","market":market,"trade_id":id,"taker_order_id":taker,"side":t.get("side"),"price":t.get("price"),"size":t.get("size"),"source_timestamp_micros":ts,"source_timestamp_ns":ts.and_then(tikr_arcus::micros_to_nanos),"source_age_ms":ts.map(|us|(received as i128-us as i128*1000-clock_offset_ns) as f64/1e6),"sequence_number":t.get("sequenceNumber"),"received_at_epoch_ns":received,"note":"public fills, not this account's executions"}))?;
      }
     }
     stats.independent_taker_sweeps=sweeps.len() as u64;
    } else if kind=="error" {
     append_jsonl(norm,&json!({"kind":"CHANNEL_ERROR","received_at_epoch_ns":received,"raw":value}))?;
    }
   },
   Some(Ok(Message::Close(_)))=>return Ok(SessionEnd::Disconnect("server close frame".into())),
   Some(Ok(_))=>{}
  }
 }}
}
async fn collect(market:&str,duration_secs:u64)->Result<()>{
 let root=root_path()?;let run=unix_run_id();let (bronze,norm,health)=project_paths(&root,&run)?;
 let mut raw=file_writer(&bronze.join("arcus_public_ws.jsonl"))?;let mut normalized=file_writer(&norm.join("market_events.jsonl"))?;
 let mut stats=Stats{started_epoch_ns:now_ns(),process_id:std::process::id(),run_id:run.clone(),status:"RUNNING".into(),..Stats::default()};
 let c=reqwest::Client::builder().timeout(Duration::from_secs(20)).build()?;
 let mut best_clock_sample=(u64::MAX,0i128);
 for _ in 0..3{
  let before=now_ns();let clock=read_rest(&c,"/v1/time",&bronze).await?;let after=now_ns();
  let server=clock.get("timeNs").and_then(Value::as_u64).ok_or_else(||anyhow!("Arcus /v1/time missing timeNs"))?;
  let round_trip=after.saturating_sub(before);
  if round_trip<best_clock_sample.0{best_clock_sample=(round_trip,(before as i128+after as i128)/2-server as i128);}
 }
 let clock_offset_ns=best_clock_sample.1;
 let fees=read_rest(&c,"/v1/feetiers",&bronze).await?;
 let markets=read_rest(&c,"/v1/markets",&bronze).await?;
 let bbo=read_rest(&c,&format!("/v1/bbo/{market}"),&bronze).await?;
 let l2=read_rest(&c,&format!("/v1/l2OrderBook/{market}?nLevels=20"),&bronze).await?;
 let trades=read_rest(&c,&format!("/v1/trades?market={market}&limit=20"),&bronze).await?;
 let market_meta=markets.get("markets").and_then(Value::as_array).and_then(|a|a.iter().find(|m|m.get("marketDisplayName").and_then(Value::as_str)==Some(market))).cloned().ok_or_else(||anyhow!("market identity is absent from live metadata"))?;
 if market_meta.get("status").and_then(Value::as_str)!=Some("ONLINE"){return Err(anyhow!("market is not ONLINE"))}
 write_json(&bronze.join("market_identity.json"),&market_meta)?;
 write_json(&bronze.join("rest_seed.json"),&json!({"bbo":bbo,"l2":l2,"recent_public_trades":trades,"fee_provenance":"public_table_only","fees":fees,"clock_offset_ns":clock_offset_ns.to_string(),"clock_sample_round_trip_ms":best_clock_sample.0 as f64/1e6,"received_at_epoch_ns":now_ns()}))?;
 let mono=Instant::now();let (ext_tx,mut ext_rx)=mpsc::channel(1024);let (stop_tx,stop_rx)=tokio::sync::watch::channel(false);let ext_task=tokio::spawn(external_reader(ext_tx,stop_rx,mono,market=="BTC-USD"));
 let stop_at=TokioInstant::now()+Duration::from_secs(duration_secs);let mut delay=1u64;
 let status_path=health.join(format!("{run}_status.json"));let mut seen_trades=HashSet::new();let mut sweeps=HashSet::new();
 let initial=json!({"status":"RUNNING","run_id":run,"pid":std::process::id(),"market":market,"started_at_epoch_ns":stats.started_epoch_ns,"stop_after_secs":duration_secs,"stop_command":format!("Stop-Process -Id {}",std::process::id()),"raw_file":bronze.join("arcus_public_ws.jsonl"),"normalized_file":norm.join("market_events.jsonl"),"fee_provenance":"public table only; account fees remain unverified"});
 write_json(&status_path,&initial)?;
 loop {
  if TokioInstant::now()>=stop_at{stats.status="DURATION_COMPLETE".into();break}
  match arcus_session(market,stop_at,&mut raw,&mut normalized,&mut stats,&mut ext_rx,mono,&status_path,&mut seen_trades,&mut sweeps,clock_offset_ns).await {
   Ok(SessionEnd::Duration)=>{stats.status="DURATION_COMPLETE".into();break},
   Ok(SessionEnd::CtrlC)=>{stats.status="STOPPED_BY_CTRL_C".into();break},
   Ok(SessionEnd::Disconnect(reason))=>{stats.arcus_disconnects+=1;stats.reconnects+=1;append_jsonl(&mut normalized,&json!({"kind":"RECONNECT","reason":reason,"at_epoch_ns":now_ns(),"quotes":"PAUSED"}))?;stats.status="RECONNECTING".into();},
   Ok(SessionEnd::SequenceGap{expected,actual})=>{stats.reconnects+=1;append_jsonl(&mut normalized,&json!({"kind":"RESNAPSHOT_REQUIRED","expected":expected,"actual":actual,"at_epoch_ns":now_ns(),"quotes":"PAUSED"}))?;stats.status="RECONNECTING_AFTER_GAP".into();},
   Err(e)=>{stats.arcus_disconnects+=1;stats.reconnects+=1;append_jsonl(&mut normalized,&json!({"kind":"RECONNECT","reason":e.to_string(),"at_epoch_ns":now_ns(),"quotes":"PAUSED"}))?;stats.status="RECONNECTING".into();}
  }
  let progress=json!({"status":stats.status,"run_id":run,"pid":stats.process_id,"market":market,"counts":{"frames":stats.arcus_frames,"l2_deltas":stats.l2_deltas,"trade_rows":stats.trade_rows,"sequence_gaps":stats.sequence_gaps},"at_epoch_ns":now_ns()});
  write_json(&status_path,&progress)?;
  tokio::select!{_=sleep(Duration::from_secs(delay))=>{},_=tokio::signal::ctrl_c()=>{stats.status="STOPPED_BY_CTRL_C".into();break}}
  delay=(delay*2).min(30);
 }
 let _=stop_tx.send(true);ext_task.abort();stats.ended_epoch_ns=now_ns();
 if stats.status.starts_with("DURATION")||stats.status=="STOPPED_BY_CTRL_C"{stats.status=stats.status.clone()}else{stats.status="PARTIAL_CAPTURE".into()}
 let final_report=json!({"schema":"arcus-mm-capture-v1","status":stats.status,"run_id":run,"pid":stats.process_id,"market":market,"started_at_epoch_ns":stats.started_epoch_ns,"ended_at_epoch_ns":stats.ended_epoch_ns,"duration_secs":stats.ended_epoch_ns.saturating_sub(stats.started_epoch_ns)/1_000_000_000,"clock_offset_ns":clock_offset_ns.to_string(),"clock_sample_round_trip_ms":best_clock_sample.0 as f64/1e6,"counts":{"arcus_frames":stats.arcus_frames,"l2_snapshots":stats.l2_snapshots,"l2_deltas":stats.l2_deltas,"l2_duplicates":stats.l2_duplicates,"sequence_gaps":stats.sequence_gaps,"trade_frames":stats.trade_frames,"trade_rows":stats.trade_rows,"unique_trade_ids":stats.unique_trade_ids,"independent_taker_sweeps":stats.independent_taker_sweeps,"external_frames":stats.external_frames,"disconnects":stats.arcus_disconnects,"reconnects":stats.reconnects},"book_age_ms":{"samples":stats.book_age_samples,"mean":if stats.book_age_samples>0{Some(stats.book_age_sum_ms/stats.book_age_samples as f64)}else{None},"max":if stats.book_age_samples>0{Some(stats.book_age_max_ms)}else{None}},"last_sequence":stats.last_sequence,"last_mid":stats.last_mid,"fees":"public table only; account tier unverified","profitability":"not measured","files":{"raw":bronze.join("arcus_public_ws.jsonl"),"normalized":norm.join("market_events.jsonl")}});
 write_json(&status_path,&final_report)?;write_json(&health.join(format!("{run}_report.json")),&final_report)?;
 println!("{}",serde_json::to_string_pretty(&final_report)?);
 Ok(())
}
async fn check(market:&str)->Result<()>{check_public(market).await?;Ok(())}
fn cost_model(fill_probability:Decimal,exit_prob:Decimal)->CostModel{
 CostModel{maker_fee_bps:Decimal::ZERO,fee_provenance:FeeProvenance::PublicTableAssumption,taker_exit_fee_bps:Decimal::new(225,2),taker_exit_probability:exit_prob,exit_slippage_bps:Decimal::ONE,required_profit_bps:Decimal::ONE,volatility_buffer_multiple:Decimal::new(5,1),fill_probability}
}
fn policy(tick:Decimal,min_qty:Decimal,min_notional:Decimal,max_order:Decimal,inventory_cap:Decimal,daily_loss:Decimal,fill:Decimal,exit:Decimal)->AdaptiveMm{
 AdaptiveMm{tick_size:tick,step_size:min_qty,tick_tiers:vec![],min_quantity:min_qty,min_notional,max_quote_notional:max_order,inventory_cap_notional:inventory_cap,daily_loss_limit:daily_loss,inventory_skew_k:Decimal::from(2),toxicity_scale_bps:Decimal::from(5),base_quote_notional:max_order,fill_probability:fill,allow_unmeasured_probe:false,costs:cost_model(fill,exit)}
}
fn market_input(book:&BookState,position:Option<Decimal>,possible_bid:Decimal,possible_ask:Decimal,prior_mid:Option<Decimal>,vol:Option<Decimal>,markout_bid:Option<Decimal>,markout_ask:Option<Decimal>)->Option<AdaptiveInput>{
 let bids=book.levels(true).into_iter().take(8).map(|(price,size)|DepthLevel{price,size}).collect::<Vec<_>>();
 let asks=book.levels(false).into_iter().take(8).map(|(price,size)|DepthLevel{price,size}).collect::<Vec<_>>();
 if bids.is_empty()||asks.is_empty(){return None}
 Some(AdaptiveInput{bids,asks,prior_mid,calibrated_reference:None,confirmed_position:position,possible_bid_quantity:possible_bid,possible_ask_quantity:possible_ask,daily_cash_pnl:Decimal::ZERO,volatility_bps:vol,bid_markout_bps:markout_bid,ask_markout_bps:markout_ask})
}
fn quote_side_json(q:&tikr_arcus::SideQuote)->Value{json!({"price":q.price.to_string(),"qty":q.quantity.to_string(),"expected_net_bps":q.expected_net_bps.map(|x|x.to_string()),"ev_status":if q.expected_net_bps.is_some(){"ESTIMATED"}else{"UNKNOWN"},"inventory_preference_bps":q.inventory_preference_bps.to_string(),"inventory_reduction_candidate":q.inventory_reduction_candidate,"sender_eligible":passive_purpose(q).is_some()})}
fn passive_purpose(q:&tikr_arcus::SideQuote)->Option<OrderPurpose>{if q.inventory_reduction_candidate&&q.expected_net_bps.is_none(){return Some(OrderPurpose::PassiveInventoryExit)}match q.expected_net_bps{Some(edge)if edge>Decimal::ZERO=>Some(OrderPurpose::ProfitQuote),None=>Some(OrderPurpose::BoundedPassiveProbe),_=>None}}
fn passive_order_request(client_id:String,is_buy:bool,q:&tikr_arcus::SideQuote,purpose:OrderPurpose)->OrderRequest{OrderRequest{client_id,price:q.price,quantity:q.quantity,is_buy,reduce_only:false,purpose,expected_net_bps:q.expected_net_bps,good_til_time_micros:now_ns()/1_000+35*24*60*60*1_000_000}}
fn entry_markout_for_side(features:&RollingFeatures,position:Decimal,is_buy:bool)->Option<Decimal>{
 let reducing=if is_buy{position<Decimal::ZERO}else{position>Decimal::ZERO};
 if reducing{return Some(if is_buy{features.bid_markout_bps()}else{features.ask_markout_bps()}.unwrap_or(Decimal::ZERO))}
 let markout=if is_buy{features.entry_bid_markout_bps()}else{features.entry_ask_markout_bps()};
 markout
}
fn quote_candidates(layers:&[Option<tikr_arcus::SideQuote>;3],book:&BookState,is_buy:bool)->[Option<QuoteCandidate>;3]{
 let visible=book.levels(is_buy);
 std::array::from_fn(|level|layers[level].as_ref().filter(|q|!q.inventory_reduction_candidate).map(|q|QuoteCandidate{price:q.price,quantity:q.quantity,visible_queue_ahead:visible.iter().find(|(price,_)|*price==q.price).map(|(_,size)|*size).unwrap_or(Decimal::ZERO)}))
}
fn touch_discovery_quote(q:&mut tikr_arcus::SideQuote,is_buy:bool,best_bid:Decimal,best_ask:Decimal,tick:Decimal){
 if q.inventory_reduction_candidate||tick<=Decimal::ZERO{return}
 q.price=if is_buy{best_bid.min(best_ask-tick)}else{best_ask.max(best_bid+tick)};
 // A public touch is not our fill. Keep the order in the explicitly bounded
 // probe lane, never promote it to an estimated profit quote.
 q.expected_net_bps=None;
}
fn gate_entry_layers(layers:&mut [Option<tikr_arcus::SideQuote>;3],is_buy:bool,fair:Decimal,markout:Option<Decimal>,strat:&AdaptiveMm,opportunity:&QuoteOpportunityModel,touch_discovery:bool)->Vec<Value>{
 let mut audits=Vec::new();
 for (level,slot) in layers.iter_mut().enumerate(){
  let Some(quote)=slot.as_ref() else{continue};
  if quote.inventory_reduction_candidate{continue}
  let evidence=opportunity.evidence(is_buy,level);
  let economics=markout.map(|flow|assess_quote_economics(is_buy,quote.price,fair,flow,evidence,strat.costs.maker_fee_bps,strat.costs.taker_exit_fee_bps,strat.costs.exit_slippage_bps,strat.costs.required_profit_bps));
  let admitted=touch_discovery||economics.is_some_and(|e|e.admitted);
  audits.push(json!({"side":if is_buy{"BUY"}else{"SELL"},"level":level+1,"quote_price":quote.price.to_string(),"quote_quantity":quote.quantity.to_string(),"captured_bps":economics.map(|e|e.captured_bps.to_string()),"post_trade_markout_bps":markout.map(|v|v.to_string()),"maker_entry_fee_bps":strat.costs.maker_fee_bps.to_string(),"forced_taker_exit_fee_bps":strat.costs.taker_exit_fee_bps.to_string(),"forced_exit_slippage_bps":strat.costs.exit_slippage_bps.to_string(),"conditional_net_bps":economics.map(|e|e.conditional_net_bps.to_string()),"required_profit_bps":strat.costs.required_profit_bps.to_string(),"completed_quote_windows":evidence.completed_windows,"strict_through":evidence.strict_through,"visible_queue_cleared":evidence.visible_queue_cleared,"public_opportunities":evidence.opportunity_count,"opportunity_rate_proxy":evidence.opportunity_rate_proxy.map(|v|v.to_string()),"opportunity_weighted_proxy_bps":economics.and_then(|e|e.opportunity_weighted_proxy_bps).map(|v|v.to_string()),"own_fill_probability":"UNKNOWN","expected_net_bps":"UNKNOWN","admitted":admitted,"status":if touch_discovery{"BOUNDED_TOUCH_DISCOVERY_EV_UNKNOWN"}else if admitted{"CONDITIONAL_ECONOMICS_AND_PUBLIC_OPPORTUNITY_PASS"}else if markout.is_none(){"MARKOUT_UNKNOWN"}else if evidence.opportunity_rate_proxy.is_none(){"PUBLIC_OPPORTUNITY_INSUFFICIENT"}else{"NET_ECONOMICS_FAIL"}}));
  if !admitted{*slot=None;}
 }
 audits
}
fn passive_inventory_target(q:&mut tikr_arcus::SideQuote,position:Decimal,entry:Decimal,best_bid:Decimal,best_ask:Decimal,tick:Decimal,maker_fee_bps:Decimal,required_profit_bps:Decimal){
 if !q.inventory_reduction_candidate||entry<=Decimal::ZERO||tick<=Decimal::ZERO{return}
 let minimum_bps=maker_fee_bps.max(Decimal::ZERO)*Decimal::from(2)+required_profit_bps.max(Decimal::ZERO);
 let target=if position>Decimal::ZERO{entry*(Decimal::ONE+minimum_bps/Decimal::from(10_000))}else{entry*(Decimal::ONE-minimum_bps/Decimal::from(10_000))};
 q.price=if position>Decimal::ZERO{((target/tick).ceil()*tick).max(best_bid+tick)}else{((target/tick).floor()*tick).min(best_ask-tick)};
 // The passive fill probability remains unknown; do not label an inventory
 // risk reduction as a positive fair-value EV merely because it clears entry.
 q.expected_net_bps=None;
}
fn owned_working_quantity(slots:&[Option<WorkingQuote>;3],ledger:&OrderLedger)->Decimal{
 // The ledger reserves ACK, modify, and cancel-in-flight orders as possible
 // exposure. Remove the same owned reservation here as well; otherwise a new
 // inventory-reducing quote briefly consumes its own reduction capacity and
 // can be canceled before the exchange's OPEN event arrives.
 slots.iter().flatten().filter_map(|working|ledger.exposures().find(|order|order.client_id==working.client_id&&!matches!(order.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected)).map(|order|(order.original-order.filled).max(Decimal::ZERO).max(order.replacement_remaining.unwrap_or(Decimal::ZERO)))).sum()
}
fn owned_quote_blockers_before_ioc(ledger:&OrderLedger)->Vec<(String,OrderPhase,bool)>{
 ledger.exposures().filter(|order|order.client_id.starts_with("arcus-mm-")&&!matches!(order.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected)).map(|order|(order.client_id.clone(),order.phase,order.order_id.is_some())).collect()
}
fn quote_ladder(q:Option<&tikr_arcus::SideQuote>,is_buy:bool,tick:Decimal,step:Decimal,min_qty:Decimal,min_notional:Decimal)->[Option<tikr_arcus::SideQuote>;3]{
 let mut levels=std::array::from_fn(|_|None);
 let Some(base)=q else{return levels};
 if tick<=Decimal::ZERO||step<=Decimal::ZERO{return levels}
 let offsets=[0i64,2,4];
 let prices:Vec<_>=offsets.iter().map(|offset|{let shift=tick*Decimal::from(*offset);if is_buy{base.price-shift}else{base.price+shift}}).collect();
 if prices.iter().any(|price|*price<=Decimal::ZERO){return levels}
 let minima:Vec<_>=prices.iter().map(|price|((min_qty.max(min_notional/price))/step).ceil()*step).collect();
 let active_levels=(1..=3).rev().find(|count|minima[..*count].iter().copied().sum::<Decimal>()<=base.quantity).unwrap_or(0);
 if active_levels==0{return levels}
 let mut sizes=[Decimal::ZERO;3];
 if active_levels==3{
  sizes[0]=(base.quantity*Decimal::new(5,1)/step).floor()*step;
  sizes[1]=(base.quantity*Decimal::new(3,1)/step).floor()*step;
  sizes[2]=(base.quantity-sizes[0]-sizes[1]).max(Decimal::ZERO);
 }else if active_levels==2{
  sizes[0]=(base.quantity*Decimal::new(6,1)/step).floor()*step;
  sizes[1]=(base.quantity-sizes[0]).max(Decimal::ZERO);
 }else{sizes[0]=base.quantity;}
 // Preserve the 50/30/20 ladder where possible, shifting size from larger
 // tiers so every submitted level satisfies venue quantity and notional floors.
 for index in 0..active_levels{
  if sizes[index]>=minima[index]{continue}
  let mut deficit=minima[index]-sizes[index];
  for donor in (0..active_levels).filter(|donor|*donor!=index).collect::<Vec<_>>(){
   let surplus=(sizes[donor]-minima[donor]).max(Decimal::ZERO);
   let moved=surplus.min(deficit);
   sizes[donor]-=moved;sizes[index]+=moved;deficit-=moved;
   if deficit.is_zero(){break}
  }
  if !deficit.is_zero(){return levels}
 }
 for (index,price) in prices.into_iter().take(active_levels).enumerate(){
  let qty=sizes[index];if qty<min_qty||qty*price<min_notional{continue}
  let mut level=base.clone();level.price=price;level.quantity=qty;
  // Only the center tier inherits the calibrated EV. Deeper tiers have their
  // own queue probability, which cannot be inferred from the center quote.
  if index>0{level.expected_net_bps=None}
  levels[index]=Some(level);
 }
 levels
}
fn cap_probe_layers(layers:&mut [Option<tikr_arcus::SideQuote>;3],max_order_notional:Decimal,max_side_notional:Decimal,step:Decimal,min_qty:Decimal,min_notional:Decimal){
 if max_order_notional<=Decimal::ZERO||max_side_notional<=Decimal::ZERO||step<=Decimal::ZERO{layers.fill(None);return}
 for slot in layers.iter_mut(){
  let Some(quote)=slot.as_mut()else{continue};
  if quote.expected_net_bps.is_some(){continue}
  if quote.price<=Decimal::ZERO{*slot=None;continue}
  quote.quantity=quote.quantity.min(((max_order_notional/quote.price)/step).floor()*step);
  if quote.quantity<min_qty||quote.quantity*quote.price<min_notional{*slot=None}
 }
 let mut total=layers.iter().flatten().map(|q|q.price*q.quantity).sum::<Decimal>();
 for slot in layers.iter_mut(){
  if total<=max_side_notional{break}
  let Some(quote)=slot.as_mut()else{continue};
  let minimum=((min_qty.max(min_notional/quote.price))/step).ceil()*step;
  let available=(quote.quantity-minimum).max(Decimal::ZERO);
  let reduction=(((total-max_side_notional)/quote.price/step).ceil()*step).min(available);
  quote.quantity-=reduction;total-=reduction*quote.price;
 }
 for slot in layers.iter_mut().rev(){
  if total<=max_side_notional{break}
  if let Some(quote)=slot.take(){total-=quote.price*quote.quantity}
 }
}
async fn shadow(market:&str,duration_secs:u64)->Result<()>{
 let venue=ArcusVenue::mainnet();let meta=venue.market(market).await?;let sym=btc_symbol(market);
 let snap=venue.snapshot(&sym).await?;let tick=d(&meta.tick_size);let min_qty=d(&meta.min_order_size);let min_notional=d(&meta.min_order_notional);
 let mut strat=policy(tick,min_qty,min_notional,Decimal::from(50),Decimal::from(500),Decimal::from(5),Decimal::ZERO,Decimal::ONE);
 strat.step_size=d(&meta.step_size);
 strat.tick_tiers=meta.tick_tiers.iter().map(|tier|Ok((tier.up_to_price.as_deref().map(Decimal::from_str).transpose()?,Decimal::from_str(&tier.tick)?))).collect::<std::result::Result<Vec<_>,rust_decimal::Error>>()?;
 let mut stream=venue.subscribe(&sym).await?;let stop=TokioInstant::now()+Duration::from_secs(duration_secs);let mut prior=None;let mut count=0u64;let mut current_mid=None;let mut features=RollingFeatures::default();let ledger=OrderLedger::default();
 println!("{}",json!({"mode":"SHADOW","market":market,"symbol":sym.base.0.as_ref(),"status":"NO_ORDERS","public_fee_assumption":"0 maker fee from public table; not account-confirmed","initial_bbo":{"bid":snap.bids.first().map(|x|x.price.0.to_string()),"ask":snap.asks.first().map(|x|x.price.0.to_string())}}));
 loop{tokio::select!{
  _=sleep_until(stop)=>break,
  event=stream.next()=>match event{
   Some(tikr_core::MarketEvent::BookUpdate{snapshot})=>{
    count+=1;let bids=snapshot.bids.iter().take(8).map(|l|DepthLevel{price:l.price.0,size:l.size.0}).collect();
    let asks=snapshot.asks.iter().take(8).map(|l|DepthLevel{price:l.price.0,size:l.size.0}).collect();
    let mid=snapshot.bids.first().zip(snapshot.asks.first()).map(|(b,a)|(b.price.0+a.price.0)/Decimal::from(2));
    if let Some(mid)=mid{features.on_mid_at(mid,now_ns());current_mid=Some(mid)}
    let input=AdaptiveInput{bids,asks,prior_mid:prior,calibrated_reference:None,confirmed_position:ledger.net_position(),possible_bid_quantity:ledger.possible_bids(),possible_ask_quantity:ledger.possible_asks(),daily_cash_pnl:ledger.realized_cash_pnl(),volatility_bps:features.volatility_1s_bps(),bid_markout_bps:features.bid_markout_bps(),ask_markout_bps:features.ask_markout_bps()};
    let decision=strat.quote(&input);
    println!("{}",json!({"kind":"SHADOW_DECISION","count":count,"snapshot_ns":snapshot.ts.0,"sequence_source":"Arcus L2 WS","mid":mid.map(|v|v.to_string()),"fair":decision.fair_price.to_string(),"inventory_ratio":decision.inventory_ratio.to_string(),"feature_provenance":{"volatility":"one-second causal mid-return standard deviation; 60s warmup, 600s trailing window, 5s refresh; bps/sqrt(second)","volatility_samples":features.volatility_1s_samples(),"markout":"public aggressor-flow markout proxy; not this account's fill markout","bid_samples":features.bid_markout_samples(),"ask_samples":features.ask_markout_samples(),"position":"unknown; authenticated account snapshot required"},"bid":decision.bid.as_ref().map(quote_side_json),"ask":decision.ask.as_ref().map(quote_side_json),"block_bid":decision.bid_block,"block_ask":decision.ask_block,"orders_sent":false}));
    prior=mid;
   },
   Some(tikr_core::MarketEvent::Trade{price,size,side,ts,..})=>{let aggressor=match side{tikr_core::Side::Bid=>AggressorSide::Buy,tikr_core::Side::Ask=>AggressorSide::Sell};if let Some(mid)=current_mid{features.on_trade(aggressor,mid);}println!("{}",json!({"kind":"PUBLIC_TRADE","price":price.0.to_string(),"size":size.0.to_string(),"side":format!("{:?}",side),"timestamp_ns":ts.0,"counts_as_own_fill":false}));},
   Some(_)=>{},
   None=>return Err(anyhow!("Arcus market stream ended; quote state must pause and resnapshot"))
  }
 }}
 println!("{}",json!({"mode":"SHADOW","events":count,"status":"STOPPED","orders_sent":false}));Ok(())
}
fn simulation()->Result<()>{
 let d=|s:&str|Decimal::from_str(s).unwrap();
 let base=d("83950");let tick=d("0.1");let unit=d("0.0001");let cap=d("5000");
 let mut strat=policy(tick,unit,d("5"),d("50"),cap,d("10"),d("0.5"),d("0.1"));
 let bids=vec![DepthLevel{price:base-d("0.1"),size:d("0.8")},DepthLevel{price:base-d("0.2"),size:d("0.6")},DepthLevel{price:base-d("0.3"),size:d("0.5")}];
 let asks=vec![DepthLevel{price:base,size:d("0.3")},DepthLevel{price:base+d("0.1"),size:d("0.5")},DepthLevel{price:base+d("0.2"),size:d("0.6")}];
 let input=|pos:Decimal,bm:Decimal,am:Decimal|AdaptiveInput{bids:bids.clone(),asks:asks.clone(),prior_mid:Some(base),calibrated_reference:None,confirmed_position:Some(pos),possible_bid_quantity:Decimal::ZERO,possible_ask_quantity:Decimal::ZERO,daily_cash_pnl:Decimal::ZERO,volatility_bps:Some(d("4")),bid_markout_bps:Some(bm),ask_markout_bps:Some(am)};
 let flat=strat.quote(&input(Decimal::ZERO,Decimal::ZERO,Decimal::ZERO));
 let long=strat.quote(&input(d("0.05"),Decimal::ZERO,Decimal::ZERO));
 let short=strat.quote(&input(d("-0.05"),Decimal::ZERO,Decimal::ZERO));
 let toxic=strat.quote(&input(Decimal::ZERO,d("-8"),Decimal::ZERO));
 let floor_bps=d("0.1")*(d("2.25")+d("1"))+d("1"); // expected 10% taker exit + slippage + target net, all bps.
 let cost_100=strat.quote(&input(Decimal::ZERO,Decimal::ZERO,Decimal::ZERO));
 strat.costs.taker_exit_probability=Decimal::ONE;let all_taker=strat.quote(&input(Decimal::ZERO,Decimal::ZERO,Decimal::ZERO));
 let mut ledger=OrderLedger::default();ledger.confirm_position(Decimal::ZERO,Decimal::ZERO);ledger.register_intent("client-1".into(),d("0.001"));ledger.mark_unknown("client-1")?;
 let pending_worst_long=ledger.worst_long();
 let mut pstate=PositionExitState::default();let exit_policy=PositionExitPolicy{take_profit_bps:d("20"),stop_loss_bps:d("20"),trailing_drawdown_bps:d("10"),timeout_ms:60_000};
 let partial_exit=pstate.evaluate(&exit_policy,d("0.0004"),base,base+d("200"),1000);
 let limits=RiskLimits{max_quote_notional:d("100"),max_inventory_notional:cap,max_daily_loss:d("10"),max_probe_notional:d("10"),max_probe_daily_loss:d("3"),max_exit_notional:d("50"),probe_costs_budgeted:true,account_fees_confirmed:false,reconciled:false,live_authorized:false};
 let gate=allow_send(&limits,&ledger,base,d("0.001"),d("-1"),Decimal::ZERO).unwrap_err();
 let output=json!({"status":"OFFLINE_SCENARIOS_COMPLETE","mode":"NO_NETWORK_ORDERS","btc_fixture":{"mid":base.to_string(),"tick_size":tick.to_string(),"min_order_size":unit.to_string(),"min_order_notional":"5","volatility_sigma_bps":"4","maker_fee_source":"public table assumption (0 ppm), not account-confirmed","expected_exit_taker_probability":"10%","expected_cost_floor_bps":floor_bps.to_string(),"conservative_100pct_taker_cost_floor_bps":"4.25","note":"illustrative model inputs; not measured fill or profitability"},"position_skew":{"flat":{"bid":flat.bid.clone().map(|q|q.price.to_string()),"ask":flat.ask.clone().map(|q|q.price.to_string()),"inventory_ratio":flat.inventory_ratio.to_string()},"long":{"bid":long.bid.clone().map(|q|q.price.to_string()),"ask":long.ask.clone().map(|q|q.price.to_string()),"inventory_ratio":long.inventory_ratio.to_string()},"short":{"bid":short.bid.clone().map(|q|q.price.to_string()),"ask":short.ask.clone().map(|q|q.price.to_string()),"inventory_ratio":short.inventory_ratio.to_string()}},"inventory_extreme_counterexample":{"net_position_btc":"0.05","fair_price":long.fair_price.to_string(),"reservation_is_below_fair":true,"ask":long.ask.as_ref().map(quote_side_json),"reason":long.ask_block},"toxicity":{"bid_markout_bps":"-8","bid":{"price":toxic.bid.clone().map(|q|q.price.to_string()),"qty":toxic.bid.clone().map(|q|q.quantity.to_string()),"size_scale":toxic.bid.clone().map(|q|q.size_scale.to_string())},"flat_bid":{"price":flat.bid.clone().map(|q|q.price.to_string()),"qty":flat.bid.clone().map(|q|q.quantity.to_string())},"other_side_kept":toxic.ask.is_some()},"exit_sensitivity":{"10pct_taker_bid_kept":cost_100.bid.is_some(),"100pct_taker_bid_kept":all_taker.bid.is_some(),"100pct_taker_quote_floor_bps":"4.25"},"unknown_order":{"phase":"UNKNOWN","worst_long_quantity":pending_worst_long.map(|x|x.to_string()),"blind_retry":false},"partial_position_exit":{"qty_from_confirmed_net_position":partial_exit.map(|x|x.quantity.to_string()),"reduce_only":partial_exit.map(|x|x.reduce_only),"side":partial_exit.map(|x|format!("{:?}",x.side))},"send_gate":{"result":format!("{:?}",gate),"orders_submitted":false},"scale":{"admitted":false,"reason":"no independent positive net-PnL windows, account-fee confirmation, or authoritative live reconciliation"}});
 println!("{}",serde_json::to_string_pretty(&output)?);Ok(())
}
fn probe()->Result<()>{
 let status=match ArcusAuthConfig::from_env(){Ok((_cfg,_signer))=>json!({"status":"CONFIG_PRESENT_PREFLIGHT_ONLY","account_fee_snapshot":"not loaded by readiness probe","orders_sent":false,"note":"Use `arcus-mm live` to run account preflight; live requires explicit ARCUS_MM_LIVE_AUTHORIZED=1"}),Err(e)=>json!({"status":"BLOCKED_MISSING_LIVE_CONFIG","reason":e.to_string(),"orders_sent":false})};
 println!("{}",serde_json::to_string_pretty(&json!({"p4":status,"network_writes":0} ))?);Ok(())
}
fn scale(evidence_file:&Path,current_cap:Decimal,hard_cap:Decimal,max_drawdown:Decimal)->Result<()>{
 let root:Value=serde_json::from_reader(File::open(evidence_file).with_context(||format!("open {}",evidence_file.display()))?)?;
 let evidence_provenance=root.get("evidenceProvenance").or_else(||root.get("fixtureProvenance")).and_then(Value::as_str).unwrap_or("UNVERIFIED_CALLER_PROVIDED_EVIDENCE").to_owned();
 let window_data=root.get("windows").cloned().unwrap_or(root);
 let windows:Vec<ExpansionWindow>=serde_json::from_value(window_data).context("evidence must be a JSON array or { windows: [...] }")?;
 let decision=evaluate_expansion(&windows,current_cap,hard_cap,max_drawdown);
 let report=json!({"p5":{"status":if decision.admitted{"BOUNDED_CANDIDATE_ONLY"}else{"REJECTED_OR_EVIDENCE_PENDING"},"admitted":decision.admitted,"candidate_cap_notional":decision.candidate_cap_notional.map(|v|v.to_string()),"lower_confidence_bound_usd":decision.lower_confidence_bound,"reason":decision.reason,"windows":windows.len(),"statistical_method":"95% two-sided Student-t over nonoverlapping independent windows; n=3 uses df=2,t=4.303","active_policy_promoted":false,"orders_sent":false},"evidence_provenance":evidence_provenance,"provenance_verified_by_cli":false,"input":evidence_file});
 println!("{}",serde_json::to_string_pretty(&report)?);Ok(())
}

#[derive(Debug,Deserialize,Serialize)]
#[serde(rename_all="camelCase")]
struct RiskWindowBaseline {
 account_address:String, account_index:u32, utc_day:u64,
 start_equity:Decimal, start_net_deposits:Decimal, started_at_epoch_ns:u64,
}
#[derive(Debug,Clone)]
struct DailyRiskReading { daily_cash_pnl:Decimal, source:String, observed_at_epoch_ns:u64 }
#[derive(Debug,Clone)]
struct WorkingQuote { client_id:String, price:Decimal, quantity:Decimal }
fn quote_write_schedule(cursor:usize,position:Option<Decimal>,bids:&[Option<WorkingQuote>;3],asks:&[Option<WorkingQuote>;3],bid_layers:&[Option<tikr_arcus::SideQuote>;3],ask_layers:&[Option<tikr_arcus::SideQuote>;3],risk_horizon_cutoff:bool)->Vec<usize>{
 let mut order=(0..12).map(|offset|(cursor+offset)%12).collect::<Vec<_>>();
 let priority=if position.is_some_and(|p|p>Decimal::ZERO){ask_layers.iter().enumerate().find(|(level,q)|asks[*level].is_none()&&q.as_ref().is_some_and(|q|passive_purpose(q).is_some())).map(|(level,_)|9+level)}
 else if position.is_some_and(|p|p<Decimal::ZERO){bid_layers.iter().enumerate().find(|(level,q)|bids[*level].is_none()&&q.as_ref().is_some_and(|q|passive_purpose(q).is_some())).map(|(level,_)|6+level)}
 else{None};
 if let Some(index)=priority{order.retain(|item|*item!=index);order.insert(0,index);}
 if risk_horizon_cutoff{
  let stale=if position.is_some_and(|p|p>Decimal::ZERO){bids.iter().enumerate().find(|(level,q)|q.is_some()&&bid_layers[*level].is_none()).map(|(level,_)|level)}
   else{asks.iter().enumerate().find(|(level,q)|q.is_some()&&ask_layers[*level].is_none()).map(|(level,_)|3+level)};
  if let Some(index)=stale{order.retain(|item|*item!=index);order.insert(0,index);}
 }
 order
}
fn stale_quote_requires_cancel(is_buy:bool,current:Decimal,target:Option<&tikr_arcus::SideQuote>,tick:Decimal)->bool{
 let Some(target)=target.filter(|q|passive_purpose(q).is_some())else{return true};
 // A two-tick change is ordinary SOL noise. During account reconciliation,
 // cancel only when the resting price is at least two bps more aggressive.
 let threshold=(target.price*Decimal::new(2,4)).max(tick*Decimal::from(2));
 if is_buy{current-target.price>=threshold}else{target.price-current>=threshold}
}
fn safe_resting_inventory_exit(is_buy:bool,price:Decimal,position:Decimal,possible_same_side:Decimal,entry:Decimal,maker_fee_bps:Decimal,required_profit_bps:Decimal)->bool{
 if entry<=Decimal::ZERO||price<=Decimal::ZERO{return false}
 let cost=maker_fee_bps.max(Decimal::ZERO)*Decimal::from(2)+required_profit_bps.max(Decimal::ZERO);
 if !is_buy&&position>Decimal::ZERO{
  possible_same_side>Decimal::ZERO&&possible_same_side<=position&&price>=entry*(Decimal::ONE+cost/Decimal::from(10_000))
 }else if is_buy&&position<Decimal::ZERO{
  possible_same_side>Decimal::ZERO&&possible_same_side<=-position&&price<=entry*(Decimal::ONE-cost/Decimal::from(10_000))
 }else{false}
}
fn keep_resting_exit(is_buy:bool,current:Decimal,target:Option<&tikr_arcus::SideQuote>,safe:bool)->bool{
 safe&&target.is_none_or(|q|if is_buy{q.price<=current}else{q.price>=current})
}
fn suppress_new_entries_at_acceptance_end(bids:&mut [Option<tikr_arcus::SideQuote>;3],asks:&mut [Option<tikr_arcus::SideQuote>;3],cutoff:bool){
 if !cutoff{return}
 for quote in bids.iter_mut().chain(asks.iter_mut()){
  if quote.as_ref().is_some_and(|q|!q.inventory_reduction_candidate){*quote=None;}
 }
}
fn suppress_new_entries_after_timeout_exit(bids:&mut [Option<tikr_arcus::SideQuote>;3],asks:&mut [Option<tikr_arcus::SideQuote>;3],latched:bool){
 if !latched{return}
 for quote in bids.iter_mut().chain(asks.iter_mut()){
  if quote.as_ref().is_some_and(|q|!q.inventory_reduction_candidate){*quote=None;}
 }
}
fn suppress_entries_without_exit_time(bids:&mut [Option<tikr_arcus::SideQuote>;3],asks:&mut [Option<tikr_arcus::SideQuote>;3],position:Decimal,age_ms:u64,timeout_ms:u64,min_exit_time_ms:u64)->bool{
 if position.is_zero()||age_ms<timeout_ms.saturating_sub(min_exit_time_ms){return false}
 let risk_side=if position>Decimal::ZERO{bids}else{asks};
 for quote in risk_side.iter_mut(){if quote.as_ref().is_some_and(|q|!q.inventory_reduction_candidate){*quote=None;}}
 true
}
fn acceptance_entry_cutoff(duration_secs:Option<u64>,remaining:Duration,position_timeout_ms:u64)->bool{
 duration_secs.is_some()&&remaining<=Duration::from_millis(position_timeout_ms).saturating_add(Duration::from_secs(30))
}
fn select_entry_sides(bids:&mut [Option<tikr_arcus::SideQuote>;3],asks:&mut [Option<tikr_arcus::SideQuote>;3],entry_sides:&str){
 if entry_sides=="SELL"{
  for quote in bids.iter_mut(){if quote.as_ref().is_some_and(|q|!q.inventory_reduction_candidate){*quote=None;}}
 }else if entry_sides=="BUY"{
  for quote in asks.iter_mut(){if quote.as_ref().is_some_and(|q|!q.inventory_reduction_candidate){*quote=None;}}
 }
}
fn cancel_retry_ready(last:Option<&Instant>)->bool{last.is_none_or(|at|at.elapsed()>=Duration::from_secs(2))}
fn clear_terminal_working_quotes(ledger:&OrderLedger,bids:&mut [Option<WorkingQuote>;3],asks:&mut [Option<WorkingQuote>;3])->Vec<String>{
 let mut cleared=Vec::new();
 for slot in bids.iter_mut().chain(asks.iter_mut()){
  let Some(working)=slot.as_ref()else{continue};
  let terminal=ledger.exposures().find(|order|order.client_id==working.client_id).is_some_and(|order|matches!(order.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected));
  if terminal{if let Some(old)=slot.take(){cleared.push(old.client_id);}}
 }
 cleared
}
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
struct PersistedOrderIntent { client_id:String, signed_quantity:String, #[serde(default)] order_id:Option<String> }
#[derive(Debug,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
struct PersistedOrderBook { account_address:String, account_index:u32, market_id:u64, intents:Vec<PersistedOrderIntent> }
struct LiveOrderStore { path:PathBuf, document:PersistedOrderBook }
struct LiveInstanceLock { _file:File, path:PathBuf }
struct RunHealthGuard { path:PathBuf, run_id:String, active:bool }
async fn shutdown_signal(){
 #[cfg(unix)]{
  if let Ok(mut terminate)=tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()){
   tokio::select!{_ = tokio::signal::ctrl_c()=>{},_ = terminate.recv()=>{}}
  }else{let _=tokio::signal::ctrl_c().await;}
 }
 #[cfg(not(unix))]{let _=tokio::signal::ctrl_c().await;}
}
impl Drop for RunHealthGuard {
 fn drop(&mut self){if self.active{let _=write_json(&self.path,&json!({"run_id":self.run_id,"status":"EXITED_WITHOUT_FINAL_RECONCILIATION","pid":std::process::id(),"ended_at_epoch_ns":now_ns(),"orders_sent_in_run":"UNKNOWN_CHECK_AUDIT_AND_ACCOUNT"}));}}
}
impl LiveInstanceLock {
 fn acquire(root:&Path,cfg:&ArcusAuthConfig)->Result<Self>{
  let dir=root.join("_work").join("arcus_mm").join("locks");fs::create_dir_all(&dir)?;
   // scheduleCancel and account request budgets are subaccount-wide. Keep one
   // controller per subaccount even when it quotes a different market.
   let path=dir.join(format!("{}-{}.lock",cfg.address.to_lowercase(),cfg.account_index));
  let mut file=OpenOptions::new().create(true).read(true).write(true).open(&path)?;
  file.try_lock().map_err(|e|anyhow!("another Arcus MM process owns the account/market lock {}: {e}",path.display()))?;
  file.set_len(0)?;writeln!(file,"pid={} started_ns={}",std::process::id(),now_ns())?;file.flush()?;
  Ok(Self{_file:file,path})
 }
}
impl Drop for LiveInstanceLock { fn drop(&mut self){let _=fs::remove_file(&self.path);} }
impl LiveOrderStore {
 fn open(root:&Path,cfg:&ArcusAuthConfig)->Result<Self>{
  let dir=root.join("_work").join("arcus_mm").join("accounts");fs::create_dir_all(&dir)?;
  let path=dir.join(format!("{}-{}-{}-orders.json",cfg.address.to_lowercase(),cfg.account_index,cfg.market_id));
  let document=if path.exists(){
   let doc:PersistedOrderBook=serde_json::from_reader(File::open(&path).with_context(||format!("open persisted live order state {}",path.display()))?)?;
   if !doc.account_address.eq_ignore_ascii_case(&cfg.address)||doc.account_index!=cfg.account_index||doc.market_id!=cfg.market_id{return Err(anyhow!("persisted live-order state identity mismatch; fail closed"))}
   doc
  }else{PersistedOrderBook{account_address:cfg.address.to_lowercase(),account_index:cfg.account_index,market_id:cfg.market_id,intents:vec![]}};
  let mut store=Self{path,document};store.save()?;Ok(store)
 }
  fn save(&mut self)->Result<()>{
   let tmp=self.path.with_extension("json.next");let mut f=File::create(&tmp)?;serde_json::to_writer_pretty(&mut f,&self.document)?;f.write_all(b"\n")?;f.flush()?;f.sync_all()?;drop(f);fs::rename(tmp,&self.path).with_context(||format!("replace durable order state {}",self.path.display()))?;Ok(())
 }
 fn restore(&self,session:&mut AuthArcusSession<ReqwestArcusHttp>)->Result<()>{
  for intent in &self.document.intents{let qty=Decimal::from_str(&intent.signed_quantity).context("invalid persisted signed order size")?;session.restore_unknown_intent(intent.client_id.clone(),qty,intent.order_id.clone())?;}Ok(())
 }
 fn remember_intent(&mut self,client_id:&str,signed_quantity:Decimal)->Result<()>{
  if let Some(old)=self.document.intents.iter_mut().find(|x|x.client_id==client_id){
   let prior=Decimal::from_str(&old.signed_quantity)?;if (prior<Decimal::ZERO)!=(signed_quantity<Decimal::ZERO){return Err(anyhow!("clientId reused for opposite-side order"))}
   if signed_quantity.abs()>prior.abs(){old.signed_quantity=signed_quantity.to_string();}
  }else{self.document.intents.push(PersistedOrderIntent{client_id:client_id.into(),signed_quantity:signed_quantity.to_string(),order_id:None});}
  self.save()
 }
 fn acknowledge(&mut self,client_id:&str,order_id:Option<String>)->Result<()>{if let Some(row)=self.document.intents.iter_mut().find(|x|x.client_id==client_id){if order_id.is_some(){row.order_id=order_id}}self.save()}
 fn sync(&mut self,session:&AuthArcusSession<ReqwestArcusHttp>)->Result<()>{
  let mut terminal=HashSet::new();
  for row in &mut self.document.intents{
   if let Some(exposure)=session.ledger().exposures().find(|o|o.client_id==row.client_id){
    if matches!(exposure.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected){terminal.insert(row.client_id.clone());continue}
    row.order_id=exposure.order_id.clone().or_else(||row.order_id.clone());
    let mut possible=exposure.signed_remaining;
    if let Some(replacement)=exposure.replacement_remaining{let magnitude=possible.abs().max(replacement.abs());possible=if possible<Decimal::ZERO{-magnitude}else{magnitude};}
    let old=Decimal::from_str(&row.signed_quantity)?;if possible.abs()>old.abs(){row.signed_quantity=possible.to_string();}
   }
  }
  self.document.intents.retain(|x|!terminal.contains(&x.client_id));self.save()
 }
 fn retire_unknown_after_flat_reconcile(&mut self,root:&Path)->Result<usize>{
  if self.document.intents.is_empty(){return Ok(0)}
  let count=self.document.intents.len();
  let archive=root.join("_work").join("arcus_mm").join("accounts").join(format!("{}-{}-{}-retired-unknown.jsonl",self.document.account_address.to_lowercase(),self.document.account_index,self.document.market_id));
  let mut out=file_writer(&archive)?;
  for intent in &self.document.intents{append_jsonl(&mut out,&json!({"kind":"INTENT_RETIRED_AFTER_AUTHORITATIVE_FLAT_RECONCILE","client_id":intent.client_id,"order_id":intent.order_id,"signed_quantity":intent.signed_quantity,"historical_fill_and_pnl_outcome":"UNKNOWN","at_epoch_ns":now_ns()}))?;}
  let previous=std::mem::take(&mut self.document.intents);
  if let Err(error)=self.save(){self.document.intents=previous;return Err(error)}
  Ok(count)
 }
}
fn live_risk_reading(root:&Path,cfg:&ArcusAuthConfig,snapshot:&tikr_arcus::AccountSnapshot)->Result<Option<DailyRiskReading>>{
 let (Some(equity),Some(net_deposits))=(snapshot.account_equity,snapshot.net_deposits) else{return Ok(None)};
 let now=now_ns();let day=now/86_400_000_000_000;
 let dir=root.join("_work").join("arcus_mm").join("risk");fs::create_dir_all(&dir)?;
 let path=dir.join(format!("risk-window-{}-{}-{day}.json",cfg.address.to_lowercase(),cfg.account_index));
 let baseline=if path.exists(){
  let loaded:RiskWindowBaseline=serde_json::from_reader(File::open(&path).with_context(||format!("open persisted risk baseline {}",path.display()))?)?;
  if !loaded.account_address.eq_ignore_ascii_case(&cfg.address)||loaded.account_index!=cfg.account_index||loaded.utc_day!=day{return Err(anyhow!("persisted risk baseline identity/day mismatch; fail closed"))}
  loaded
 }else{
  let fresh=RiskWindowBaseline{account_address:cfg.address.to_lowercase(),account_index:cfg.account_index,utc_day:day,start_equity:equity,start_net_deposits:net_deposits,started_at_epoch_ns:now};
  // Create once. A restart reuses this exact baseline instead of resetting loss.
  let mut file=OpenOptions::new().write(true).create_new(true).open(&path).with_context(||format!("create persisted risk baseline {}",path.display()))?;
   serde_json::to_writer_pretty(&mut file,&fresh)?;file.write_all(b"\n")?;file.flush()?;file.sync_all()?;fresh
 };
 Ok(Some(DailyRiskReading{
  daily_cash_pnl:(equity-baseline.start_equity)-(net_deposits-baseline.start_net_deposits),
  source:"Arcus account equity change minus net deposits; UTC-day baseline persisted on E data root".into(),
  observed_at_epoch_ns:now,
 }))
}
fn ticks_from_metadata(meta:&tikr_arcus::MarketMetadata)->Result<Vec<(Option<Decimal>,Decimal)>>{
 meta.tick_tiers.iter().map(|tier|Ok((tier.up_to_price.as_deref().map(Decimal::from_str).transpose()?,Decimal::from_str(&tier.tick)?))).collect::<std::result::Result<Vec<_>,rust_decimal::Error>>().map_err(Into::into)
}
fn exit_policy_from_env()->Result<PositionExitPolicy>{
 let decimal=|name:&str,default:&str|->Result<Decimal>{let value=std::env::var(name).unwrap_or_else(|_|default.into());let parsed=Decimal::from_str(&value).with_context(||format!("{name} must be a decimal number"))?;if parsed<=Decimal::ZERO{return Err(anyhow!("{name} must be positive"))}Ok(parsed)};
 let timeout_secs=std::env::var("ARCUS_MM_POSITION_TIMEOUT_SECS").unwrap_or_else(|_|"300".into()).parse::<u64>().context("ARCUS_MM_POSITION_TIMEOUT_SECS must be an integer")?;
 if timeout_secs==0||timeout_secs>86_400{return Err(anyhow!("ARCUS_MM_POSITION_TIMEOUT_SECS must be 1..=86400"))}
 Ok(PositionExitPolicy{take_profit_bps:decimal("ARCUS_MM_TAKE_PROFIT_BPS","20")?,stop_loss_bps:decimal("ARCUS_MM_STOP_LOSS_BPS","50")?,trailing_drawdown_bps:decimal("ARCUS_MM_TRAILING_DRAWDOWN_BPS","15")?,timeout_ms:timeout_secs*1_000})
}
fn live_config_block(reason:&str){println!("{}",json!({"p4":{"status":"BLOCKED_NO_NETWORK_WRITES","reason":reason,"orders_sent":false}}));}
fn rate_limit_delay_ms(error:&tikr_arcus::AuthError)->Option<u64>{
 if let tikr_arcus::AuthError::Http{status:429,body}=error{
  let from_body=serde_json::from_str::<Value>(body).ok().and_then(|v|v.get("retryAfterMs").and_then(Value::as_u64));
  Some(from_body.unwrap_or(10_000).clamp(5_000,30_000))
 }else{None}
}
async fn authenticated_preflight()->Result<()>{
 let(mut cfg,signer)=match ArcusAuthConfig::from_env(){Ok(v)=>v,Err(e)=>{live_config_block(&e.to_string());return Ok(())}};
 let venue=ArcusVenue::with_urls(&cfg.rest_base,&cfg.ws_url);
 let meta=match venue.market(&cfg.market).await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("Arcus market metadata unavailable: {e}"));return Ok(())}};
 if meta.status!="ONLINE"{live_config_block("market is not ONLINE");return Ok(())}
 cfg.set_market_metadata(meta.market_id,d(&meta.tick_size),d(&meta.step_size))?;
 let mut session=AuthArcusSession::new(cfg.clone(),signer,ReqwestArcusHttp::new(&cfg.rest_base)?)?;
 if let Err(e)=session.validate_api_key_identity().await{live_config_block(&format!("registered API key does not match configured address/subaccount: {e}"));return Ok(())}
 if let Err(e)=session.sync_server_time().await{live_config_block(&format!("Arcus time synchronization unavailable: {e}"));return Ok(())}
 let snapshot=match session.reconcile().await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("authenticated account reconciliation failed: {e}"));return Ok(())}};
 let ready=snapshot.net_position.is_zero()&&snapshot.open_orders.is_empty()&&snapshot.non_owned_open_order_count==0&&snapshot.position_units_verified;
 let recent_fills:Vec<Value>=snapshot.recent_fills.iter().map(|fill|json!({"trade_id":fill.trade_id,"order_ref":fill.order_ref,"side":if fill.is_buy{"BUY"}else{"SELL"},"quantity":fill.quantity.to_string(),"price":fill.price.to_string(),"fee_paid":fill.fee_paid.map(|v|v.to_string()),"timestamp_micros":fill.timestamp_micros})).collect();
 let report=json!({"status":if ready{"READ_ONLY_PREFLIGHT_CLEAR"}else{"READ_ONLY_PREFLIGHT_REVIEW_REQUIRED"},"network_writes":false,"market":cfg.market,"market_id":meta.market_id,"market_status":meta.status,"tick_size":meta.tick_size,"step_size":meta.step_size,"min_order_size":meta.min_order_size,"min_order_notional":meta.min_order_notional,"net_position":snapshot.net_position.to_string(),"average_entry_price":snapshot.average_entry_price.to_string(),"position_units_verified":snapshot.position_units_verified,"position_units_diagnostic":snapshot.position_units_diagnostic,"open_orders_for_market":snapshot.open_orders.len(),"subaccount_non_owned_open_orders":snapshot.non_owned_open_order_count,"account_equity":snapshot.account_equity.map(|v|v.to_string()),"account_fee_status":if session.account_fee_snapshot().is_some(){"ACCOUNT_STATS_CONFIRMED"}else{"UNKNOWN"},"recent_fill_count":recent_fills.len(),"recent_fills":recent_fills,"queue_fill_probability":"UNKNOWN"});
 println!("{}",serde_json::to_string_pretty(&report)?);
 Ok(())
}
async fn reconcile_persisted_state()->Result<()>{
 let(mut cfg,signer)=match ArcusAuthConfig::from_env(){Ok(v)=>v,Err(e)=>{live_config_block(&e.to_string());return Ok(())}};
 let venue=ArcusVenue::with_urls(&cfg.rest_base,&cfg.ws_url);
 let meta=match venue.market(&cfg.market).await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("Arcus market metadata unavailable: {e}"));return Ok(())}};
 if meta.status!="ONLINE"||cfg.market_id!=0&&meta.market_id!=cfg.market_id{live_config_block("market identity/status is not authoritative; persisted intents retained");return Ok(())}
 cfg.set_market_metadata(meta.market_id,d(&meta.tick_size),d(&meta.step_size))?;
 let root=root_path()?;let _instance_lock=LiveInstanceLock::acquire(&root,&cfg)?;let mut session=AuthArcusSession::new(cfg.clone(),signer,ReqwestArcusHttp::new(&cfg.rest_base)?)?;
 if let Err(e)=session.validate_api_key_identity().await{live_config_block(&format!("registered API key identity check failed: {e}; persisted intents retained"));return Ok(())}
 if let Err(e)=session.sync_server_time().await{live_config_block(&format!("Arcus time synchronization unavailable: {e}; persisted intents retained"));return Ok(())}
 let mut store=LiveOrderStore::open(&root,&cfg)?;store.restore(&mut session)?;
 let snapshot=match session.reconcile().await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("authoritative account reconciliation failed: {e}; persisted intents retained"));return Ok(())}};
 store.sync(&session)?;
 let safe=snapshot.position_units_verified&&snapshot.net_position.is_zero()&&snapshot.open_orders.is_empty()&&snapshot.non_owned_open_order_count==0;
 if !safe{println!("{}",serde_json::to_string_pretty(&json!({"status":"REVIEW_REQUIRED_PERSISTED_INTENTS_RETAINED","network_writes":false,"market":cfg.market,"position":snapshot.net_position.to_string(),"position_units_verified":snapshot.position_units_verified,"market_open_orders":snapshot.open_orders.len(),"subaccount_non_owned_open_orders":snapshot.non_owned_open_order_count,"remaining_persisted_intents":store.document.intents.len()}))?);return Ok(())}
 let retired=store.retire_unknown_after_flat_reconcile(&root)?;
 println!("{}",serde_json::to_string_pretty(&json!({"status":"AUTHORITATIVE_FLAT_RECONCILED","network_writes":false,"market":cfg.market,"position":"0","market_open_orders":0,"subaccount_non_owned_open_orders":0,"retired_unknown_intents":retired,"historical_fill_and_pnl_outcome":"UNKNOWN; retained in retired-unknown journal","active_persisted_intents":store.document.intents.len()}))?);
 Ok(())
}
async fn flatten_market()->Result<()>{
 let(mut cfg,signer)=match ArcusAuthConfig::from_env(){Ok(v)=>v,Err(e)=>{live_config_block(&e.to_string());return Ok(())}};
 if !cfg.risk_limits.live_authorized{live_config_block("ARCUS_MM_LIVE_AUTHORIZED is not 1");return Ok(())}
 let venue=ArcusVenue::with_urls(&cfg.rest_base,&cfg.ws_url);
 let meta=match venue.market(&cfg.market).await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("Arcus market metadata unavailable: {e}"));return Ok(())}};
 if meta.status!="ONLINE"{live_config_block("market is not ONLINE; cannot safely submit a reduce-only IOC");return Ok(())}
 cfg.set_market_metadata(meta.market_id,d(&meta.tick_size),d(&meta.step_size))?;
  let root=root_path()?;let _instance_lock=LiveInstanceLock::acquire(&root,&cfg)?;
 let mut session=AuthArcusSession::new(cfg.clone(),signer,ReqwestArcusHttp::new(&cfg.rest_base)?)?;
  let mut order_store=LiveOrderStore::open(&root,&cfg)?;order_store.restore(&mut session)?;
 if let Err(e)=session.validate_api_key_identity().await{live_config_block(&format!("registered API key identity check failed: {e}"));return Ok(())}
 if let Err(e)=session.sync_server_time().await{live_config_block(&format!("Arcus time synchronization unavailable: {e}"));return Ok(())}
  let mut snapshot=match session.reconcile().await{Ok(v)=>{order_store.sync(&session)?;v},Err(e)=>{live_config_block(&format!("account reconciliation failed: {e}"));return Ok(())}};
 if !snapshot.open_orders.is_empty(){live_config_block(&format!("{} market open orders remain; refusing to overlap a reduce-only close",snapshot.open_orders.len()));return Ok(())}
 if snapshot.net_position.is_zero(){println!("{}",json!({"status":"ALREADY_FLAT_CONFIRMED","market":cfg.market,"position":"0","orders_sent":0}));return Ok(())}
 let mut submissions=0u32;
 for _ in 0..3{
  let position=snapshot.net_position;
  let book=match venue.snapshot(&btc_symbol(&cfg.market)).await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("fresh market book unavailable: {e}"));break}};
  let is_buy=position<Decimal::ZERO;
  let price=if is_buy{book.asks.first().map(|l|l.price.0)}else{book.bids.first().map(|l|l.price.0)};
  let Some(price)=price.filter(|p|*p>Decimal::ZERO)else{live_config_block("fresh BBO side missing; refusing close");break};
  let qty=((cfg.risk_limits.max_exit_notional/price).min(snapshot.net_position.abs())/cfg.step_size).floor()*cfg.step_size;
  if qty.is_zero(){live_config_block("residual is below market quantity step; cannot submit exact reduce-only close");break}
  let id=format!("arcus-exit-{}",now_ns());
   order_store.remember_intent(&id,if is_buy{qty}else{-qty})?;
   let receipt=match session.place_order(OrderRequest{client_id:id.clone(),price,quantity:qty,is_buy,reduce_only:true,purpose:OrderPurpose::ReduceOnlyExit,expected_net_bps:None,good_til_time_micros:now_ns()/1_000+35*24*60*60*1_000_000},ActualRiskInput{daily_cash_pnl:None,pnl_is_authoritative:false}).await{Ok(v)=>v,Err(e)=>{order_store.sync(&session)?;live_config_block(&format!("reduce-only IOC rejected or unresolved: {e}"));break}};
   order_store.acknowledge(&id,receipt.order_id.clone())?;order_store.sync(&session)?;
  submissions+=1;
  println!("{}",json!({"kind":"REDUCE_ONLY_IOC","market":cfg.market,"side":if is_buy{"BUY"}else{"SELL"},"quantity":qty.to_string(),"limit_price":price.to_string(),"phase":format!("{:?}",receipt.phase),"order_id":receipt.order_id}));
  tokio::time::sleep(Duration::from_millis(300)).await;
   snapshot=match session.reconcile().await{Ok(v)=>{order_store.sync(&session)?;v},Err(e)=>{live_config_block(&format!("post-exit account reconciliation failed: {e}"));break}};
  if !snapshot.open_orders.is_empty(){live_config_block("reduce-only IOC status is not terminal; no retry will be sent");break}
  if snapshot.net_position.is_zero(){break}
 }
 let status=if snapshot.net_position.is_zero()&&snapshot.open_orders.is_empty(){"FLAT_CONFIRMED"}else{"RESIDUAL_POSITION_REQUIRES_RECONCILIATION"};
 println!("{}",serde_json::to_string_pretty(&json!({"status":status,"market":cfg.market,"final_net_position":snapshot.net_position.to_string(),"remaining_market_open_orders":snapshot.open_orders.len(),"position_units_verified":snapshot.position_units_verified,"position_units_diagnostic":snapshot.position_units_diagnostic,"reduce_only_ioc_submissions":submissions,"network_writes":submissions>0}))?);
 Ok(())
}
async fn controlled_run(duration_secs:Option<u64>)->Result<()>{
 if duration_secs.is_some_and(|d|d==0||d>86_400){return Err(anyhow!("bounded live duration must be 1..=86400 seconds; omit it for continuous operation"))}
 let quote_write_interval_ms=std::env::var("ARCUS_MM_QUOTE_WRITE_INTERVAL_MS").unwrap_or_else(|_|"20000".into()).parse::<u64>().context("ARCUS_MM_QUOTE_WRITE_INTERVAL_MS must be an integer")?;
 if !(5_000..=120_000).contains(&quote_write_interval_ms){return Err(anyhow!("ARCUS_MM_QUOTE_WRITE_INTERVAL_MS must be 5000..=120000"))}
 let quote_write_interval=Duration::from_millis(quote_write_interval_ms);
 // Keep the inventory exit target independent of the new-entry admission
 // hurdle. The former is a realized round-trip objective, not an EV claim.
 let passive_exit_target_bps=std::env::var("ARCUS_MM_PASSIVE_EXIT_TARGET_BPS").unwrap_or_else(|_|"1".into()).parse::<Decimal>().context("ARCUS_MM_PASSIVE_EXIT_TARGET_BPS must be decimal bps")?;
 if !(Decimal::new(5,1)..=Decimal::from(10)).contains(&passive_exit_target_bps){return Err(anyhow!("ARCUS_MM_PASSIVE_EXIT_TARGET_BPS must be 0.5..=10 bps"))}
 let exit_policy=exit_policy_from_env()?;
 let min_exit_time_secs=std::env::var("ARCUS_MM_MIN_PASSIVE_EXIT_TIME_SECS").unwrap_or_else(|_|"60".into()).parse::<u64>().context("ARCUS_MM_MIN_PASSIVE_EXIT_TIME_SECS must be an integer")?;
 let min_exit_time_ms=min_exit_time_secs.checked_mul(1_000).ok_or_else(||anyhow!("ARCUS_MM_MIN_PASSIVE_EXIT_TIME_SECS is too large"))?;
 if min_exit_time_ms==0||min_exit_time_ms>exit_policy.timeout_ms{return Err(anyhow!("ARCUS_MM_MIN_PASSIVE_EXIT_TIME_SECS must be 1..=ARCUS_MM_POSITION_TIMEOUT_SECS"))}
 let (mut cfg,signer)=match ArcusAuthConfig::from_env(){Ok(v)=>v,Err(e)=>{live_config_block(&e.to_string());return Ok(())}};
 if !cfg.risk_limits.live_authorized{live_config_block("ARCUS_MM_LIVE_AUTHORIZED is not 1");return Ok(())}
 let venue=ArcusVenue::with_urls(&cfg.rest_base,&cfg.ws_url);
 let meta=match venue.market(&cfg.market).await{Ok(v)=>v,Err(e)=>{live_config_block(&format!("Arcus market metadata unavailable: {e}"));return Ok(())}};
 if meta.status!="ONLINE"||cfg.market_id!=0&&meta.market_id!=cfg.market_id||cfg.tick_size>Decimal::ZERO&&d(&meta.tick_size)!=cfg.tick_size||cfg.step_size>Decimal::ZERO&&d(&meta.step_size)!=cfg.step_size{live_config_block("configured market identity/tick/step conflicts with current ONLINE Arcus metadata");return Ok(())}
 cfg.set_market_metadata(meta.market_id,d(&meta.tick_size),d(&meta.step_size))?;
 let root=root_path()?;let run=unix_run_id();let work=root.join("_work").join("arcus_mm").join(&run);let health=root.join("health").join("arcus_mm");fs::create_dir_all(&work)?;fs::create_dir_all(&health)?;
 let _instance_lock=LiveInstanceLock::acquire(&root,&cfg)?;
 let audit_path=work.join("controlled_events.jsonl");let mut audit=file_writer(&audit_path)?;
 let mut session=AuthArcusSession::new(cfg.clone(),signer,ReqwestArcusHttp::new(&cfg.rest_base)?)?;
 let mut order_store=LiveOrderStore::open(&root,&cfg)?;order_store.restore(&mut session)?;
 if let Err(e)=session.validate_api_key_identity().await{live_config_block(&format!("registered API key does not match configured address/subaccount: {e}"));return Ok(())}
 if let Err(e)=session.sync_server_time().await{live_config_block(&format!("Arcus time synchronization unavailable: {e}"));return Ok(())}
 let started=now_ns();let end=duration_secs.map(|secs|TokioInstant::now()+Duration::from_secs(secs));
 let mut report=json!({"run_id":run,"status":"STARTING","pid":std::process::id(),"market":cfg.market,"duration_secs":duration_secs,"continuous":duration_secs.is_none(),"audit_file":audit_path,"writes_are_signed":true});
  let health_path=health.join(format!("{run}_controlled.json"));write_json(&health_path,&report)?;
  let mut health_guard=RunHealthGuard{path:health_path.clone(),run_id:run.clone(),active:true};
 let initial=session.reconcile().await?;order_store.sync(&session)?;
 if !session.ledger().reconciled(){live_config_block("persisted order intent remains unresolved after authoritative account reconciliation; no DMS armed and no new orders sent");return Ok(())}
 if initial.non_owned_open_order_count>0{live_config_block(&format!("SUBACCOUNT_NOT_EXCLUSIVE: {} active orders are outside arcus-mm ownership; DMS is subaccount-wide, refusing to arm it",initial.non_owned_open_order_count));return Ok(())}
 let initial_risk=live_risk_reading(&root,&cfg,&initial)?;
 let mut events=match session.connect_control_stream().await{
  Ok(stream)=>stream,
  Err(tikr_arcus::AuthError::AccessBlocked(reason))=>{live_config_block(&format!("ACCESS_BLOCKED: {reason}"));return Ok(())},
  Err(e)=>return Err(e.into()),
 };
 let deadman=match session.arm_deadman(now_ns()/1_000+60_000_000).await{
  Ok(ack)=>ack,
  Err(e)=>{
   let reason=e.to_string();
   let status=if reason.contains("schedule cancel trigger limit reached"){"BLOCKED_DEADMAN_DAILY_QUOTA"}else{"BLOCKED_DEADMAN_ARM"};
   report=json!({"run_id":run,"status":status,"reason":reason,"pid":std::process::id(),"market":cfg.market,"signed_submissions":0,"confirmed_initial_position":initial.net_position.to_string(),"initial_open_orders":initial.open_orders.len(),"audit_file":audit_path,"ended_at_epoch_ns":now_ns()});
   write_json(&health_path,&report)?;health_guard.active=false;
   println!("{}",serde_json::to_string(&report)?);
   return Err(e.into())
  }
 };
 // The strategy budget is per side. The bounded-probe limit is per order,
 // so a $30 HYPE side can use three venue-minimum tiers below $25 each.
 let probe_budget=cfg.risk_limits.max_quote_notional;
 let mut strat=policy(d(&meta.tick_size),d(&meta.min_order_size),d(&meta.min_order_notional),probe_budget,cfg.risk_limits.max_inventory_notional,cfg.risk_limits.max_daily_loss,Decimal::ZERO,Decimal::ONE);
 strat.step_size=d(&meta.step_size);strat.tick_tiers=ticks_from_metadata(&meta)?;
 strat.allow_unmeasured_probe=(cfg.risk_limits.probe_costs_budgeted||session.account_fee_snapshot().is_some())&&cfg.risk_limits.max_probe_notional>Decimal::ZERO&&cfg.risk_limits.max_probe_daily_loss>Decimal::ZERO;
 let touch_discovery_requested=std::env::var("ARCUS_MM_TOUCH_DISCOVERY").ok().as_deref()==Some("1");
 let touch_discovery=touch_discovery_requested&&duration_secs.is_some()&&strat.allow_unmeasured_probe;
 if touch_discovery_requested&&!touch_discovery{return Err(anyhow!("touch discovery requires a bounded duration and configured probe budget"))}
 let entry_sides=std::env::var("ARCUS_MM_ENTRY_SIDES").unwrap_or_else(|_|"BOTH".into()).to_ascii_uppercase();
 if !matches!(entry_sides.as_str(),"BOTH"|"BUY"|"SELL"){return Err(anyhow!("ARCUS_MM_ENTRY_SIDES must be BOTH, BUY, or SELL"))}
 let max_entry_volatility=std::env::var("ARCUS_MM_MAX_ENTRY_VOLATILITY_1S_BPS").ok().map(|raw|Decimal::from_str(&raw).map_err(|_|anyhow!("invalid ARCUS_MM_MAX_ENTRY_VOLATILITY_1S_BPS"))).transpose()?;
 if max_entry_volatility.is_some_and(|limit|limit<=Decimal::ZERO){return Err(anyhow!("ARCUS_MM_MAX_ENTRY_VOLATILITY_1S_BPS must be positive"))}
 if let Some(fee)=session.account_fee_snapshot(){strat.costs.maker_fee_bps=fee.maker_fee_bps;strat.costs.taker_exit_fee_bps=fee.taker_fee_bps;strat.costs.fee_provenance=FeeProvenance::AccountConfirmed;}
 else if let (Some(maker),Some(taker))=(cfg.research_maker_fee_bps,cfg.research_taker_fee_bps){strat.costs.maker_fee_bps=maker;strat.costs.taker_exit_fee_bps=taker;strat.costs.fee_provenance=FeeProvenance::ConfiguredUpperBound;}
 let mut exit_state=PositionExitState::default();let mut book=BookState::default();let mut features=RollingFeatures::default();let mut opportunity=QuoteOpportunityModel::default();let mut current_mid=None;let mut prior_mid=None;let mut last_book_event_ns=0u64;let mut stale_book_paused=false;let mut crossed_book_updates=0u8;let mut crossed_book_resnapshots=0u8;let mut last_crossed_resnapshot:Option<Instant>=None;let mut book_unseeded_since:Option<Instant>=None;let mut snapshot_reconnects=0u8;
 let mut observed_taker_sweeps=HashSet::<String>::new();let mut recent_taker_sweeps=VecDeque::<String>::new();let mut observed_trade_ids=HashSet::<String>::new();let mut recent_trade_ids=VecDeque::<String>::new();
 let mut working_bid:[Option<WorkingQuote>;3]=std::array::from_fn(|_|None);let mut working_ask:[Option<WorkingQuote>;3]=std::array::from_fn(|_|None);let mut quote_cursor=0usize;let mut last_quote_write=[Instant::now()-quote_write_interval;2];let mut cancel_requested:HashMap<String,Instant>=HashMap::new();let mut last_decision_audit=Instant::now()-Duration::from_secs(1);
 // Existing inventory without persisted fill-age evidence is timed out on
 // startup. New positions start their clock on the first confirmed snapshot.
 let mut position_sign=if initial.net_position.is_zero(){None}else{Some(initial.net_position>Decimal::ZERO)};
 let mut position_since=if initial.net_position.is_zero(){None}else{Some(Instant::now()-Duration::from_millis(exit_policy.timeout_ms))};
 let mut timeout_exit_latched=false;
 let mut dms=tokio::time::interval_at(TokioInstant::now()+Duration::from_secs(30),Duration::from_secs(30));dms.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
  let mut account_reconcile_tick=tokio::time::interval_at(TokioInstant::now()+Duration::from_secs(5),Duration::from_secs(5));account_reconcile_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
  let mut account_dirty=false;
  let mut rate_pause_until:Option<Instant>=None;let mut rate_limit_failures=0u8;let mut dms_suspended=false;let mut recovering_from_rate_limit=false;
 let mut decisions=0u64;let mut submissions=0u64;let mut gaps=0u64;let mut reconciliations=1u64;let mut reconnects=0u64;let mut stop_reason="duration_complete".to_string();
 append_jsonl(&mut audit,&json!({"kind":"START","run_id":run,"market":cfg.market,"at_epoch_ns":started,"confirmed_initial_position":initial.net_position.to_string(),"initial_open_orders":initial.open_orders.len(),"daily_risk_pnl":initial_risk.as_ref().map(|r|r.daily_cash_pnl.to_string()),"daily_risk_source":initial_risk.as_ref().map(|r|r.source.clone()),"deadman":deadman,"account_fee_source":session.account_fee_snapshot().map(|f|f.source.clone()),"account_fee_status":if session.account_fee_snapshot().is_some(){"ACCOUNT_STATS_CONFIRMED"}else{"UNKNOWN"},"maker_fee_bps":strat.costs.maker_fee_bps.to_string(),"taker_fee_bps":strat.costs.taker_exit_fee_bps.to_string(),"passive_exit_target_bps":passive_exit_target_bps.to_string(),"entry_sides":entry_sides,"max_entry_volatility_1s_bps":max_entry_volatility.map(|v|v.to_string()),"quote_mode":if touch_discovery{"BOUNDED_TOUCH_DISCOVERY_EV_UNKNOWN"}else if strat.allow_unmeasured_probe{"BOUNDED_PASSIVE_PROBE"}else{"NO_QUOTE_UNTIL_COST_BUDGET_CONFIGURED"},"queue_fill_probability":"UNKNOWN; probes make no expected-EV claim","probe_max_order_notional":cfg.risk_limits.max_probe_notional.to_string(),"probe_daily_loss_ceiling":cfg.risk_limits.max_probe_daily_loss.to_string(),"fee_budget_provenance":if session.account_fee_snapshot().is_some(){"ACCOUNT_STATS_CONFIRMED"}else if cfg.risk_limits.probe_costs_budgeted{"CONFIGURED_UPPER_BOUND"}else{"UNKNOWN"}}))?;
let loop_result:Result<()> = async {
'run:loop{tokio::select!{
  _=shutdown_signal()=>{stop_reason="shutdown_signal".into();break 'run;},
  _=async{if let Some(end)=end{sleep_until(end).await}else{std::future::pending::<()>().await}}=>break,
   _=dms.tick(),if !dms_suspended=>{
    let ack=session.refresh_deadman(now_ns()/1_000+60_000_000).await?;
   append_jsonl(&mut audit,&json!({"kind":"DEADMAN_REFRESH","at_epoch_ns":now_ns(),"status":ack.get("status")}))?;
  },
   _=account_reconcile_tick.tick()=>{
    if rate_pause_until.is_some_and(|until|Instant::now()<until){continue 'run}
    cancel_requested.retain(|_,at|at.elapsed()<Duration::from_secs(60));
    let reconcile_started=Instant::now();let was_dirty=account_dirty;
    match session.reconcile().await{
     Ok(snapshot)=>{reconciliations+=1;order_store.sync(&session)?;rate_pause_until=None;rate_limit_failures=0;append_jsonl(&mut audit,&json!({"kind":"ACCOUNT_RECONCILED","at_epoch_ns":now_ns(),"duration_ms":reconcile_started.elapsed().as_millis(),"was_dirty":was_dirty,"net_position":snapshot.net_position.to_string(),"open_orders":snapshot.open_orders.len()}))?;if snapshot.non_owned_open_order_count>0{stop_reason=format!("subaccount_non_owned_orders_appeared:{}",snapshot.non_owned_open_order_count);break 'run}if dms_suspended{let pending=session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected)).map(|o|o.client_id.clone()).collect::<Vec<_>>();if !pending.is_empty(){for id in pending{let _=session.cancel_order(&id).await;}account_dirty=true;continue 'run}session.arm_deadman(now_ns()/1_000+60_000_000).await?;dms_suspended=false;}account_dirty=false;if snapshot.net_position.is_zero(){recovering_from_rate_limit=false;}for id in clear_terminal_working_quotes(session.ledger(),&mut working_bid,&mut working_ask){append_jsonl(&mut audit,&json!({"kind":"WORKING_QUOTE_RELEASED_AFTER_RECONCILE","client_id":id,"at_epoch_ns":now_ns()}))?;}},
     Err(e)=>{if let Some(delay_ms)=rate_limit_delay_ms(&e){rate_limit_failures=rate_limit_failures.saturating_add(1);rate_pause_until=Some(Instant::now()+Duration::from_millis(delay_ms));session.invalidate_snapshot();recovering_from_rate_limit=true;if !dms_suspended{let short_deadline=now_ns()/1_000+8_000_000;let _=session.refresh_deadman(short_deadline).await;dms_suspended=true;}let owned=session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected)).map(|o|o.client_id.clone()).collect::<Vec<_>>();for id in owned{let _=session.cancel_order(&id).await;}append_jsonl(&mut audit,&json!({"kind":"RATE_LIMIT_PAUSE","retry_after_ms":delay_ms,"consecutive_failures":rate_limit_failures,"at_epoch_ns":now_ns(),"quotes":"PAUSED_CANCEL_REQUESTED"}))?;if rate_limit_failures>=3{stop_reason=format!("repeated_account_rate_limit:{e}");break 'run}continue 'run}stop_reason=format!("account_event_reconcile_failed:{e}");break 'run},
    }
   },
  maybe=events.next()=>{
   let Some(event)=maybe else{stop_reason="websocket_event_stream_ended".into();break 'run};
   if let Some(signal)=event.get("_transport").and_then(Value::as_str){
    append_jsonl(&mut audit,&json!({"kind":"WS_TRANSPORT_SIGNAL","signal":signal,"at_epoch_ns":now_ns(),"quotes":"PAUSED"}))?;
    let _=session.reconcile().await?;reconciliations+=1;reconnects+=1;
    events=match session.connect_control_stream().await{Ok(stream)=>stream,Err(tikr_arcus::AuthError::AccessBlocked(reason))=>{stop_reason=format!("ACCESS_BLOCKED:{reason}");break 'run},Err(e)=>{stop_reason=format!("resubscribe_failed:{e}");break 'run}};book=BookState::default();current_mid=None;prior_mid=None;last_book_event_ns=0;features.reset_market_history();opportunity.reset();
     session.refresh_deadman(now_ns()/1_000+60_000_000).await?;
    append_jsonl(&mut audit,&json!({"kind":"RECONNECTED_AFTER_EVENT_GAP","at_epoch_ns":now_ns(),"quotes":"WAIT_FRESH_SNAPSHOT"}))?;
    continue
   }
   let channel=event.get("channel").and_then(Value::as_str).unwrap_or("");let kind=event.get("type").and_then(Value::as_str).unwrap_or("");
   if channel=="positions"||channel=="orders"||channel=="userFills"{
    if let Err(e)=session.apply_account_event(&event){
     append_jsonl(&mut audit,&json!({"kind":"ACCOUNT_EVENT_REJECTED_FORCE_RECONCILE","channel":channel,"event_type":kind,"contents":audit_account_contents(&event),"reason":e.to_string(),"at_epoch_ns":now_ns(),"orders":"PAUSED_UNTIL_RECONCILED"}))?;
      session.invalidate_snapshot();account_dirty=true;continue
    }
     account_dirty=true;
     for id in clear_terminal_working_quotes(session.ledger(),&mut working_bid,&mut working_ask){append_jsonl(&mut audit,&json!({"kind":"WORKING_QUOTE_RELEASED_TERMINAL_EVENT","client_id":id,"at_epoch_ns":now_ns()}))?;}
     if channel=="userFills"&&kind=="channel_data"{
     let contents=event.get("contents").unwrap_or(&Value::Null);
      let rows=contents.as_array().or_else(||contents.get("fills").and_then(Value::as_array));
      let rows=rows.map(|items|items.iter().collect::<Vec<_>>()).unwrap_or_else(||vec![contents]);
      for row in rows{
       let price=row.get("price").and_then(|v|if let Some(s)=v.as_str(){Decimal::from_str(s).ok()}else{Decimal::from_str(&v.to_string()).ok()});
       if let (Some(id),Some(side),Some(price))=(row.get("tradeId").and_then(Value::as_str),row.get("side").and_then(Value::as_str),price){
        match side{"BUY"=>{features.on_account_fill(id,true,price,now_ns());},"SELL"=>{features.on_account_fill(id,false,price,now_ns());},_=>{}}
       }
     }
    }
    append_jsonl(&mut audit,&json!({"kind":"ACCOUNT_EVENT","channel":channel,"event_type":kind,"contents":audit_account_contents(&event),"at_epoch_ns":now_ns(),"net_position":session.ledger().net_position().map(|v|v.to_string()),"ledger_reconciled":session.ledger().reconciled()}))?;
    continue
   }
   if channel=="l2OrderbookUpdates"&&(kind=="subscribed"||kind=="channel_data"){
    match book.apply(&event){
     Ok(BookUpdate::Snapshot{sequence})=>{book_unseeded_since=None;snapshot_reconnects=0;append_jsonl(&mut audit,&json!({"kind":"FRESH_SNAPSHOT","sequence":sequence,"at_epoch_ns":now_ns()}))?;},
     Ok(BookUpdate::Delta{sequence})=>{let _=sequence;},
     Ok(BookUpdate::Duplicate{..})=>continue,
     Err(tikr_arcus::SequenceError::Unseeded)=>{
      // Ignore deltas until a subscribed snapshot arrives, but recover if the
      // existing socket never delivers one after the resubscribe request.
      let waiting_since=*book_unseeded_since.get_or_insert_with(Instant::now);
      if waiting_since.elapsed()>=Duration::from_secs(3){
       if snapshot_reconnects>=2{stop_reason="marketdata_snapshot_missing_after_reconnect".into();append_jsonl(&mut audit,&json!({"kind":"MARKETDATA_SNAPSHOT_RECOVERY_EXHAUSTED","attempts":snapshot_reconnects,"at_epoch_ns":now_ns(),"quotes":"STOPPED"}))?;break 'run}
       snapshot_reconnects=snapshot_reconnects.saturating_add(1);
       append_jsonl(&mut audit,&json!({"kind":"MARKETDATA_SNAPSHOT_TIMEOUT_RECONNECT","attempt":snapshot_reconnects,"waited_ms":waiting_since.elapsed().as_millis(),"at_epoch_ns":now_ns(),"quotes":"PAUSED_CANCEL_OWNED_RECONNECT"}))?;
       for id in session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")&&matches!(o.phase,OrderPhase::Open|OrderPhase::PartiallyFilled)).map(|o|o.client_id.clone()).collect::<Vec<_>>(){let _=session.cancel_order(&id).await;}
       let _=session.reconcile().await?;reconciliations+=1;order_store.sync(&session)?;
       events=match session.connect_control_stream().await{Ok(stream)=>stream,Err(tikr_arcus::AuthError::AccessBlocked(reason))=>{stop_reason=format!("ACCESS_BLOCKED:{reason}");break 'run},Err(e)=>{stop_reason=format!("marketdata_snapshot_reconnect_failed:{e}");break 'run}};
       reconnects+=1;book=BookState::default();current_mid=None;prior_mid=None;last_book_event_ns=0;features.reset_market_history();opportunity.reset();book_unseeded_since=None;continue 'run
      }
      if waiting_since.elapsed()<Duration::from_millis(100){append_jsonl(&mut audit,&json!({"kind":"WAIT_FRESH_SNAPSHOT","reason":"delta_before_resubscribe_snapshot","at_epoch_ns":now_ns(),"quotes":"PAUSED"}))?;}
      continue
     },
     Err(tikr_arcus::SequenceError::Gap{expected,actual})=>{
      gaps+=1;append_jsonl(&mut audit,&json!({"kind":"SEQUENCE_GAP","expected":expected,"actual":actual,"at_epoch_ns":now_ns(),"quotes":"PAUSED_CANCEL_RECONCILE_RESUBSCRIBE"}))?;
      for id in session.ledger().exposures().filter(|o|matches!(o.phase,OrderPhase::Open|OrderPhase::PartiallyFilled)).map(|o|o.client_id.clone()).collect::<Vec<_>>(){let _=session.cancel_order(&id).await;}
      let _=session.reconcile().await?;reconciliations+=1;session.resubscribe_market_data().await?;book=BookState::default();current_mid=None;prior_mid=None;last_book_event_ns=0;features.reset_market_history();opportunity.reset();continue
     },
     Err(e)=>{stop_reason=format!("invalid_book:{e}");break 'run}
    }
    last_book_event_ns=now_ns();
    if crossed_book(&book){
     crossed_book_updates=crossed_book_updates.saturating_add(1);
     if crossed_book_updates>=3{
      crossed_book_updates=0;
      if last_crossed_resnapshot.is_some_and(|at|at.elapsed()>Duration::from_secs(30)){crossed_book_resnapshots=0}
      crossed_book_resnapshots=crossed_book_resnapshots.saturating_add(1);last_crossed_resnapshot=Some(Instant::now());
      append_jsonl(&mut audit,&json!({"kind":"CROSSED_BOOK_RESNAPSHOT","sequence":book.last_sequence(),"attempt":crossed_book_resnapshots,"best_bid":book.best_bid().map(|(p,_)|p.to_string()),"best_ask":book.best_ask().map(|(p,_)|p.to_string()),"at_epoch_ns":now_ns()}))?;
      for id in session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")&&matches!(o.phase,OrderPhase::Open|OrderPhase::PartiallyFilled)).map(|o|o.client_id.clone()).collect::<Vec<_>>(){let _=session.cancel_order(&id).await;}
      account_dirty=true;order_store.sync(&session)?;
      if crossed_book_resnapshots>=3{stop_reason="repeated_crossed_book_after_resnapshot".into();break 'run}
      let _=session.reconcile().await?;reconciliations+=1;order_store.sync(&session)?;session.resubscribe_market_data().await?;book=BookState::default();current_mid=None;prior_mid=None;last_book_event_ns=0;features.reset_market_history();opportunity.reset();continue
     }
     continue
    }
    crossed_book_updates=0;
    let feed_age=source_age_ms(event.get("contents").and_then(|c|c.get("timestamp")).and_then(Value::as_u64),now_ns());
    // Arcus attaches source timestamps to snapshots but often omits them on
    // deltas; recorded captures show snapshot source lag up to 8.6 seconds.
    // Use a 10-second limit only where a source timestamp exists and rely on
    // contiguous live sequence updates for untimestamped deltas.
    if !source_age_admissible(feed_age){
     if !stale_book_paused{append_jsonl(&mut audit,&json!({"kind":"STALE_BOOK_SOURCE_TIMESTAMP","source_age_ms":feed_age,"max_age_ms":10_000,"at_epoch_ns":now_ns(),"quotes":"PAUSE_AND_CANCEL_OWNED"}))?;stale_book_paused=true;}
     for id in session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")&&matches!(o.phase,OrderPhase::Open|OrderPhase::PartiallyFilled)).map(|o|o.client_id.clone()).collect::<Vec<_>>(){let _=session.cancel_order(&id).await;}
     continue
    }
    stale_book_paused=false;
    let Some((bid,_))=book.best_bid()else{continue};let Some((ask,_))=book.best_ask()else{continue};let mid=(bid+ask)/Decimal::from(2);
    // A visible queue snapshot at submission is not our exchange rank. Record
    // every subsequent L2 change at an owned quote price, including changes
    // caused by cancellations, so own fills can be studied against the actual
    // queue lifecycle and cross-channel global sequence.
    let mut quote_queue_changes=Vec::new();
    for (is_buy,working) in [(true,&working_bid),(false,&working_ask)]{
     let key=if is_buy{"bids"}else{"asks"};
     let changed=event.get("contents").and_then(|c|c.get(key)).and_then(Value::as_array);
     for (level,slot) in working.iter().enumerate(){
      let Some(quote)=slot else{continue};
      let touched=changed.is_some_and(|levels|levels.iter().any(|row|row.as_array().and_then(|parts|parts.first()).and_then(Value::as_str).and_then(|value|Decimal::from_str(value).ok())==Some(quote.price)));
      if touched{
       let visible=book.levels(is_buy).into_iter().find(|(price,_)|*price==quote.price).map(|(_,quantity)|quantity).unwrap_or(Decimal::ZERO);
       quote_queue_changes.push(json!({"client_id":quote.client_id,"side":if is_buy{"BUY"}else{"SELL"},"layer":level+1,"quote_price":quote.price.to_string(),"working_quantity":quote.quantity.to_string(),"visible_at_quote_price":visible.to_string()}));
      }
     }
    }
    if !quote_queue_changes.is_empty(){append_jsonl(&mut audit,&json!({"kind":"OWN_QUOTE_LEVEL_CHANGE","at_epoch_ns":now_ns(),"market_sequence":book.last_sequence(),"global_sequence_id":event.get("contents").and_then(|c|c.get("globalSequenceId")),"best_bid":bid.to_string(),"best_ask":ask.to_string(),"source_age_ms":feed_age,"quotes":quote_queue_changes}))?;}
    prior_mid=current_mid;current_mid=Some(mid);features.on_mid_at(mid,now_ns());
    let risk_now=session.account_snapshot().map(|s|live_risk_reading(&root,&cfg,s)).transpose()?.flatten();
    let net=session.ledger().net_position();let entry=session.account_snapshot().map(|s|s.average_entry_price).unwrap_or(Decimal::ZERO);
    if let Some(pos)=net.filter(|p|!p.is_zero()){
     let sign=pos>Decimal::ZERO;
     if position_sign!=Some(sign)||position_since.is_none(){position_sign=Some(sign);position_since=Some(Instant::now());}
     let age=position_since.map(|since|since.elapsed().as_millis().min(u64::MAX as u128) as u64).unwrap_or(300_000);
     let exit_inflight=session.ledger().exposures().any(|o|o.client_id.starts_with("arcus-exit-")&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected));
     if let Some(exit)=exit_state.evaluate(&exit_policy,pos,entry,mid,age).filter(|_|!exit_inflight){
       if account_dirty||!session.account_is_fresh(){account_dirty=true;append_jsonl(&mut audit,&json!({"kind":"EXIT_WAITING_FOR_ACCOUNT_RECONCILE","at_epoch_ns":now_ns(),"reason":format!("{:?}",exit.reason)}))?;continue}
      let blockers=owned_quote_blockers_before_ioc(session.ledger());
      if !blockers.is_empty(){
       if let Some((id,_,_))=blockers.iter().find(|(_,phase,has_id)|matches!(phase,OrderPhase::Open|OrderPhase::PartiallyFilled)||matches!(phase,OrderPhase::Acknowledged|OrderPhase::PendingModify)&&*has_id).filter(|(id,_,_)|cancel_retry_ready(cancel_requested.get(id))){
        if let Err(e)=session.cancel_order(id).await{order_store.sync(&session)?;stop_reason=format!("pre_exit_cancel_unconfirmed:{e}");break 'run}
        cancel_requested.insert(id.clone(),Instant::now());account_dirty=true;submissions+=1;order_store.sync(&session)?;
        append_jsonl(&mut audit,&json!({"kind":"PRE_EXIT_ALO_CANCEL_SUBMITTED","client_id":id,"at_epoch_ns":now_ns()}))?;
       }
       append_jsonl(&mut audit,&json!({"kind":"EXIT_WAITING_FOR_OWN_ALO_CANCEL","blocking_orders":blockers.len(),"reason":format!("{:?}",exit.reason),"at_epoch_ns":now_ns()}))?;
       continue
      }
      let (price,_)=if exit.side==tikr_core::Side::Ask{book.best_bid().ok_or_else(||anyhow!("exit needs live bid"))?}else{book.best_ask().ok_or_else(||anyhow!("exit needs live ask"))?};
      let chunk=(cfg.risk_limits.max_exit_notional/price).min(cfg.max_order_size).min(exit.quantity);
      let qty=(chunk/strat.step_size).floor()*strat.step_size;
      if qty>Decimal::ZERO{
       if session.ledger().reconciled(){let snap=risk_now.as_ref();let id=format!("arcus-exit-{}",now_ns());let signed_qty=if exit.side==tikr_core::Side::Bid{qty}else{-qty};order_store.remember_intent(&id,signed_qty)?;let request=OrderRequest{client_id:id.clone(),price,quantity:qty,is_buy:exit.side==tikr_core::Side::Bid,purpose:OrderPurpose::ReduceOnlyExit,reduce_only:true,expected_net_bps:None,good_til_time_micros:now_ns()/1_000+35*24*60*60*1_000_000};let out=match session.place_order(request,ActualRiskInput{daily_cash_pnl:snap.map(|s|s.daily_cash_pnl),pnl_is_authoritative:snap.is_some()}).await{Ok(v)=>v,Err(e)=>{order_store.sync(&session)?;stop_reason=format!("reduce_only_exit_rejected_or_unknown:{e}");break 'run}};account_dirty=true;order_store.acknowledge(&id,out.order_id.clone())?;order_store.sync(&session)?;submissions+=1;if exit.reason==tikr_arcus::ExitReason::Timeout&&!timeout_exit_latched{timeout_exit_latched=true;append_jsonl(&mut audit,&json!({"kind":"TIMEOUT_EXIT_REENTRY_DISABLED","scope":"remainder_of_bounded_run","reason":"timeout IOC was submitted; retain only inventory-reducing passive quotes and do not start another inventory cycle","at_epoch_ns":now_ns()}))?;}append_jsonl(&mut audit,&json!({"kind":"EXIT_SUBMITTED","client_id":out.client_id,"phase":format!("{:?}",out.phase),"reason":format!("{:?}",exit.reason),"side":format!("{:?}",exit.side),"quantity":qty.to_string(),"reduce_only":true,"tif":"IOC","daily_risk_snapshot_valid":snap.is_some(),"exit_chunk_notional":(qty*price).to_string(),"at_epoch_ns":now_ns()}))?;}
      }else{append_jsonl(&mut audit,&json!({"kind":"DUST_BLOCKED","position":pos.to_string(),"minimum_quantity":strat.min_quantity.to_string(),"exit_chunk_notional":cfg.risk_limits.max_exit_notional.to_string(),"inventory_retained":true,"at_epoch_ns":now_ns()}))?;}
     }
    }else{position_sign=None;position_since=None;}
    let position=net;let signed_position=position.unwrap_or(Decimal::ZERO);
    let possible_bids=if signed_position<Decimal::ZERO{(session.ledger().possible_bids()-owned_working_quantity(&working_bid,session.ledger())).max(Decimal::ZERO)}else{session.ledger().possible_bids()};
    let possible_asks=if signed_position>Decimal::ZERO{(session.ledger().possible_asks()-owned_working_quantity(&working_ask,session.ledger())).max(Decimal::ZERO)}else{session.ledger().possible_asks()};
    let bid_flow=entry_markout_for_side(&features,signed_position,true);let ask_flow=entry_markout_for_side(&features,signed_position,false);
    let discover_flat=touch_discovery&&signed_position.is_zero();
    let mut input=market_input(&book,position,possible_bids,possible_asks,prior_mid,features.volatility_1s_bps(),bid_flow.or(if discover_flat{Some(Decimal::ZERO)}else{None}),ask_flow.or(if discover_flat{Some(Decimal::ZERO)}else{None}));
    let Some(mut input)=input.take()else{continue};input.daily_cash_pnl=risk_now.as_ref().map(|r|r.daily_cash_pnl).unwrap_or(-cfg.risk_limits.max_daily_loss);
    let mut decision=strat.quote(&input);decisions+=1;
    if let Some(q)=decision.bid.as_mut(){passive_inventory_target(q,signed_position,entry,bid,ask,strat.tick_size,strat.costs.maker_fee_bps,passive_exit_target_bps);}
    if let Some(q)=decision.ask.as_mut(){passive_inventory_target(q,signed_position,entry,bid,ask,strat.tick_size,strat.costs.maker_fee_bps,passive_exit_target_bps);}
    if discover_flat{
     if let Some(q)=decision.bid.as_mut(){touch_discovery_quote(q,true,bid,ask,strat.tick_size);}
     if let Some(q)=decision.ask.as_mut(){touch_discovery_quote(q,false,bid,ask,strat.tick_size);}
    }
    let audit_decision=last_decision_audit.elapsed()>=Duration::from_secs(1);
    if audit_decision{append_jsonl(&mut audit,&json!({"kind":"ENTRY_FLOW_EVIDENCE","basis":"independent public taker sweeps; worse of causal 5s and 30s means; negative values remain eligible for quote-level full-cycle assessment","volatility_1s_bps":features.volatility_1s_bps().map(|v|v.to_string()),"volatility_1s_samples":features.volatility_1s_samples(),"bid_markout_bps":features.entry_bid_markout_bps().map(|v|v.to_string()),"ask_markout_bps":features.entry_ask_markout_bps().map(|v|v.to_string()),"bid_samples_5s_30s":features.entry_bid_samples(),"ask_samples_5s_30s":features.entry_ask_samples(),"at_epoch_ns":now_ns()}))?;}
    if audit_decision{let bb=book.best_bid();let ba=book.best_ask();let mid=bb.zip(ba).map(|((bid,_),(ask,_))|(bid+ask)/Decimal::from(2));append_jsonl(&mut audit,&json!({"kind":"QUOTE_DECISION","sequence":book.last_sequence(),"fair":decision.fair_price.to_string(),"mid":mid.map(|v|v.to_string()),"best_bid":bb.map(|(p,q)|json!({"price":p.to_string(),"quantity":q.to_string()})),"best_ask":ba.map(|(p,q)|json!({"price":p.to_string(),"quantity":q.to_string()})),"book":audit_book(&book),"bid":decision.bid.as_ref().map(quote_side_json),"ask":decision.ask.as_ref().map(quote_side_json),"bid_block":decision.bid_block,"ask_block":decision.ask_block,"markout":{"horizon_ms":1000,"bid_source":if features.own_bid_markout_samples()>0&&features.bid_markout_samples()>0{"own_and_public_worst_mean"}else if features.own_bid_markout_samples()>0{"own_fill_mid_drift"}else{"public_flow_proxy"},"bid_own_samples":features.own_bid_markout_samples(),"bid_public_samples":features.bid_markout_samples(),"ask_source":if features.own_ask_markout_samples()>0&&features.ask_markout_samples()>0{"own_and_public_worst_mean"}else if features.own_ask_markout_samples()>0{"own_fill_mid_drift"}else{"public_flow_proxy"},"ask_own_samples":features.own_ask_markout_samples(),"ask_public_samples":features.ask_markout_samples()},"daily_risk_snapshot_valid":risk_now.is_some(),"at_epoch_ns":now_ns()}))?;last_decision_audit=Instant::now();}
    let mut bid_layers=quote_ladder(decision.bid.as_ref(),true,strat.tick_size,strat.step_size,strat.min_quantity,strat.min_notional);
    let mut ask_layers=quote_ladder(decision.ask.as_ref(),false,strat.tick_size,strat.step_size,strat.min_quantity,strat.min_notional);
    cap_probe_layers(&mut bid_layers,cfg.risk_limits.max_probe_notional,cfg.risk_limits.max_quote_notional,strat.step_size,strat.min_quantity,strat.min_notional);
    cap_probe_layers(&mut ask_layers,cfg.risk_limits.max_probe_notional,cfg.risk_limits.max_quote_notional,strat.step_size,strat.min_quantity,strat.min_notional);
    opportunity.observe_candidates(now_ns(),quote_candidates(&bid_layers,&book,true),quote_candidates(&ask_layers,&book,false));
    let mut economics_audit=gate_entry_layers(&mut bid_layers,true,decision.fair_price,bid_flow,&strat,&opportunity,discover_flat);
    economics_audit.extend(gate_entry_layers(&mut ask_layers,false,decision.fair_price,ask_flow,&strat,&opportunity,discover_flat));
    for row in &mut economics_audit{
     let selected=entry_sides=="BOTH"||row["side"].as_str()==Some(entry_sides.as_str());
     row["selected_by_entry_side"]=json!(selected);
     if !selected{row["admitted"]=json!(false);row["status"]=json!("SIDE_POLICY_EXCLUDED");}
    }
    select_entry_sides(&mut bid_layers,&mut ask_layers,&entry_sides);
    if let Some(limit)=max_entry_volatility{
     if input.volatility_bps.is_none_or(|value|value>limit){
      let mut withheld=0;
      for slot in bid_layers.iter_mut().chain(ask_layers.iter_mut()){
       if slot.as_ref().is_some_and(|quote|!quote.inventory_reduction_candidate){*slot=None;withheld+=1;}
      }
      if withheld>0{for row in &mut economics_audit{if row["admitted"]==true{row["admitted"]=json!(false);row["status"]=json!("REGIME_VOLATILITY_EXCLUDED");}}}
      if withheld>0&&audit_decision{append_jsonl(&mut audit,&json!({"kind":"REGIME_ENTRY_CUTOFF","basis":"forward candidate from own completed inventory cycles; inventory-reducing quotes remain available","observed_volatility_1s_bps":input.volatility_bps.map(|v|v.to_string()),"max_entry_volatility_1s_bps":limit.to_string(),"withheld_entry_layers":withheld,"at_epoch_ns":now_ns()}))?;}
     }
    }
    let inventory_age_ms=position_since.map(|since|since.elapsed().as_millis().min(u64::MAX as u128) as u64).unwrap_or(0);
    let inventory_horizon_cutoff=suppress_entries_without_exit_time(&mut bid_layers,&mut ask_layers,signed_position,inventory_age_ms,exit_policy.timeout_ms,min_exit_time_ms);
    if inventory_horizon_cutoff&&audit_decision{append_jsonl(&mut audit,&json!({"kind":"INVENTORY_HORIZON_ENTRY_CUTOFF","reason":"new same-direction fill would have less than the configured minimum time for passive inventory exit before timeout IOC","position":signed_position.to_string(),"inventory_age_ms":inventory_age_ms,"position_timeout_ms":exit_policy.timeout_ms,"min_passive_exit_time_ms":min_exit_time_ms,"risk_increasing_side":if signed_position>Decimal::ZERO{"BUY"}else{"SELL"},"at_epoch_ns":now_ns()}))?;}
    if audit_decision{append_jsonl(&mut audit,&json!({"kind":"QUOTE_LEVEL_ECONOMICS","basis":if discover_flat{"bounded top-of-book discovery; forced taker economics logged but not used as profit claim; public opportunity is not own fill probability"}else{"20s non-overlapping public quote windows by side and level; conservative forced taker exit; public opportunity proxy is not own fill probability"},"levels":economics_audit,"at_epoch_ns":now_ns()}))?;}
    // Give every new entry its full configured inventory timeout plus a
    // reconciliation buffer before bounded shutdown would force an IOC.
    let acceptance_cutoff=end.as_ref().is_some_and(|deadline|acceptance_entry_cutoff(duration_secs,deadline.saturating_duration_since(TokioInstant::now()),exit_policy.timeout_ms));
    suppress_new_entries_at_acceptance_end(&mut bid_layers,&mut ask_layers,acceptance_cutoff);
    suppress_new_entries_after_timeout_exit(&mut bid_layers,&mut ask_layers,timeout_exit_latched);
    if acceptance_cutoff&&audit_decision{append_jsonl(&mut audit,&json!({"kind":"ACCEPTANCE_ENTRY_CUTOFF","reason":"remaining acceptance time is at most inventory timeout plus 30 seconds; retain inventory-reducing quotes","position_timeout_ms":exit_policy.timeout_ms,"at_epoch_ns":now_ns()}))?;}
    let quote_paused=risk_now.is_none()||!session.ledger().reconciled()||account_dirty||!session.account_is_fresh()||(recovering_from_rate_limit&&net.is_some_and(|p|!p.is_zero()));
    if quote_paused&&rate_pause_until.is_none(){
     let mut stale=Vec::new();
     for (is_buy,working,targets) in [(true,&working_bid,&bid_layers),(false,&working_ask,&ask_layers)]{
      for (level,slot) in working.iter().enumerate(){
       let Some(current)=slot else{continue};
       let cancelable=session.ledger().exposures().find(|o|o.client_id==current.client_id).is_some_and(|o|matches!(o.phase,OrderPhase::Open|OrderPhase::PartiallyFilled)||matches!(o.phase,OrderPhase::Acknowledged|OrderPhase::PendingModify)&&o.order_id.is_some());
       let possible=if is_buy{session.ledger().possible_bids()}else{session.ledger().possible_asks()};
       let safe=risk_now.is_some()&&session.ledger().reconciled()&&session.account_is_fresh()&&safe_resting_inventory_exit(is_buy,current.price,signed_position,possible,entry,strat.costs.maker_fee_bps,passive_exit_target_bps);
       if cancelable&&cancel_retry_ready(cancel_requested.get(&current.client_id))&&(risk_now.is_none()||!safe&&stale_quote_requires_cancel(is_buy,current.price,targets[level].as_ref(),strat.tick_size)){
        stale.push((current.client_id.clone(),is_buy,level,current.price,targets[level].as_ref().map(|q|q.price)));
       }
      }
     }
     for (id,is_buy,level,old_price,target_price) in stale{
      if let Err(e)=session.cancel_order(&id).await{order_store.sync(&session)?;stop_reason=format!("stale_quote_cancel_unconfirmed:{e}");break 'run}
      cancel_requested.insert(id.clone(),Instant::now());account_dirty=true;last_quote_write[usize::from(!is_buy)]=Instant::now();submissions+=1;order_store.sync(&session)?;
      append_jsonl(&mut audit,&json!({"kind":"STALE_QUOTE_CANCEL_DURING_RECONCILE","client_id":id,"side":if is_buy{"BUY"}else{"SELL"},"layer":level+1,"old_price":old_price.to_string(),"target_price":target_price.map(|x|x.to_string()),"at_epoch_ns":now_ns()}))?;
     }
    }
    if risk_now.is_none(){if audit_decision{append_jsonl(&mut audit,&json!({"kind":"QUOTE_PAUSED","reason":"daily_risk_unavailable","at_epoch_ns":now_ns()}))?;}continue}
    if !session.ledger().reconciled(){if audit_decision{append_jsonl(&mut audit,&json!({"kind":"QUOTE_PAUSED","reason":"ledger_unreconciled","at_epoch_ns":now_ns()}))?;}continue}
     if recovering_from_rate_limit&&net.is_some_and(|p|!p.is_zero()){if audit_decision{append_jsonl(&mut audit,&json!({"kind":"QUOTE_PAUSED","reason":"rate_limit_recovery_with_inventory","at_epoch_ns":now_ns()}))?;}continue}
     if account_dirty||!session.account_is_fresh(){if audit_decision{append_jsonl(&mut audit,&json!({"kind":"QUOTE_PAUSED","reason":if account_dirty{"account_event_pending_reconciliation"}else{"account_snapshot_stale"},"at_epoch_ns":now_ns()}))?;}account_dirty=true;continue}
    if audit_decision{append_jsonl(&mut audit,&json!({"kind":"QUOTE_LADDER","sequence":book.last_sequence(),"bid_layers":bid_layers.iter().enumerate().filter_map(|(i,q)|q.as_ref().map(|v|json!({"layer":i+1,"price":v.price.to_string(),"quantity":v.quantity.to_string(),"expected_net_bps":v.expected_net_bps.map(|x|x.to_string()),"ev_status":if v.expected_net_bps.is_some(){"ESTIMATED"}else{"UNKNOWN"}}))).collect::<Vec<_>>(),"ask_layers":ask_layers.iter().enumerate().filter_map(|(i,q)|q.as_ref().map(|v|json!({"layer":i+1,"price":v.price.to_string(),"quantity":v.quantity.to_string(),"expected_net_bps":v.expected_net_bps.map(|x|x.to_string()),"ev_status":if v.expected_net_bps.is_some(){"ESTIMATED"}else{"UNKNOWN"}}))).collect::<Vec<_>>(),"at_epoch_ns":now_ns()}))?;}
    let bids_unmapped=session.ledger().possible_bids()>Decimal::ZERO&&working_bid.iter().all(Option::is_none);
    let asks_unmapped=session.ledger().possible_asks()>Decimal::ZERO&&working_ask.iter().all(Option::is_none);
    for index in quote_write_schedule(quote_cursor,net,&working_bid,&working_ask,&bid_layers,&ask_layers,inventory_horizon_cutoff){
     if !session.ledger().reconciled(){break}
     let existing_pass=index<6;let slot=index%6;let is_buy=slot<3;let level=slot%3;let side_index=usize::from(!is_buy);
     let (maybe_quote,working,unmapped)=if is_buy{(bid_layers[level].as_ref(),&mut working_bid[level],bids_unmapped)}else{(ask_layers[level].as_ref(),&mut working_ask[level],asks_unmapped)};
     if working.is_some()!=existing_pass{continue}
     let maybe_quote=maybe_quote.filter(|q|passive_purpose(q).is_some());
     if let Some(current)=working.as_ref().cloned(){
      let possible=if is_buy{session.ledger().possible_bids()}else{session.ledger().possible_asks()};
      let safe=safe_resting_inventory_exit(is_buy,current.price,signed_position,possible,entry,strat.costs.maker_fee_bps,passive_exit_target_bps);
      if keep_resting_exit(is_buy,current.price,maybe_quote,safe){continue}
      if let Some(q)=maybe_quote{
       let price_change=!strat.keep_or_reprice(current.price,q.price);let size_change=(current.quantity-q.quantity).abs()>=strat.step_size;
       if price_change||size_change{append_jsonl(&mut audit,&json!({"kind":"WORKING_QUOTE_REPRICE_CANDIDATE","client_id":current.client_id,"layer":level+1,"old_price":current.price.to_string(),"new_price":q.price.to_string(),"write_interval_ready":last_quote_write[side_index].elapsed()>=quote_write_interval,"account_fresh":session.account_is_fresh(),"ledger_reconciled":session.ledger().reconciled(),"at_epoch_ns":now_ns()}))?;}
       if (price_change||size_change)&&last_quote_write[side_index].elapsed()>=quote_write_interval{
         if !session.ledger().reconciled()||!session.account_is_fresh(){account_dirty=true;append_jsonl(&mut audit,&json!({"kind":"ORDER_WRITE_PAUSED_UNRECONCILED","operation":"modify","client_id":current.client_id,"at_epoch_ns":now_ns()}))?;break}
        let reconciled_phase=session.ledger().exposures().find(|o|o.client_id==current.client_id).map(|o|o.phase);
        match reconciled_phase{
         Some(OrderPhase::Open|OrderPhase::PartiallyFilled)=>{},
         Some(OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected)|None=>{
           *working=None;
          append_jsonl(&mut audit,&json!({"kind":"WORKING_ORDER_TERMINAL_AFTER_RECONCILE","client_id":current.client_id,"phase":reconciled_phase.map(|phase|format!("{:?}",phase)),"at_epoch_ns":now_ns()}))?;
          continue
         },
          Some(phase)=>{append_jsonl(&mut audit,&json!({"kind":"ORDER_WRITE_PAUSED_UNRECONCILED","operation":"modify","client_id":current.client_id,"phase":format!("{:?}",phase),"at_epoch_ns":now_ns()}))?;continue}
        }
        let current_risk=session.account_snapshot().map(|s|live_risk_reading(&root,&cfg,s)).transpose()?.flatten();let Some(current_risk)=current_risk else{continue};
        let purpose=passive_purpose(q).unwrap();
        let prior_filled=session.ledger().exposures().find(|o|o.client_id==current.client_id).map(|o|o.filled).unwrap_or(Decimal::ZERO);
        let mut replacement=passive_order_request(current.client_id.clone(),is_buy,q,purpose);replacement.quantity+=prior_filled;
        order_store.remember_intent(&current.client_id,if is_buy{replacement.quantity}else{-replacement.quantity})?;
         let receipt=session.modify_order(replacement,ActualRiskInput{daily_cash_pnl:Some(current_risk.daily_cash_pnl),pnl_is_authoritative:true}).await?;account_dirty=true;order_store.acknowledge(&current.client_id,receipt.order_id.clone())?;order_store.sync(&session)?;
         *working=Some(WorkingQuote{client_id:current.client_id.clone(),price:q.price,quantity:q.quantity});last_quote_write[side_index]=Instant::now();submissions+=1;quote_cursor=(index+1)%12;
        let queue_ahead=book.levels(is_buy).into_iter().find(|(price,_)|*price==q.price).map(|(_,quantity)|if current.price==q.price{(quantity-current.quantity).max(Decimal::ZERO)}else{quantity}).unwrap_or(Decimal::ZERO);
        append_jsonl(&mut audit,&json!({"kind":"ALO_MODIFY_SUBMITTED","client_id":current.client_id,"order_id":receipt.order_id,"layer":level+1,"phase":format!("{:?}",receipt.phase),"old_price":current.price.to_string(),"new_price":q.price.to_string(),"new_queue_ahead_estimate":queue_ahead.to_string(),"old_quantity":current.quantity.to_string(),"new_quantity":q.quantity.to_string(),"at_epoch_ns":now_ns()}))?;
         break
       }
       }else if cancel_retry_ready(cancel_requested.get(&current.client_id)){
         let _=session.cancel_order(&current.client_id).await?;cancel_requested.insert(current.client_id.clone(),Instant::now());account_dirty=true;last_quote_write[side_index]=Instant::now();submissions+=1;quote_cursor=(index+1)%12;order_store.sync(&session)?;
       append_jsonl(&mut audit,&json!({"kind":"ALO_CANCEL_SUBMITTED","client_id":current.client_id,"layer":level+1,"at_epoch_ns":now_ns()}))?;
        break
      }
      continue
     }
     let Some(q)=maybe_quote else{continue};
     if unmapped||last_quote_write[side_index].elapsed()<quote_write_interval{continue}
      if !session.ledger().reconciled()||!session.account_is_fresh(){account_dirty=true;append_jsonl(&mut audit,&json!({"kind":"ORDER_WRITE_PAUSED_UNRECONCILED","operation":"place","side":if is_buy{"BUY"}else{"SELL"},"layer":level+1,"at_epoch_ns":now_ns()}))?;break}
     let current_risk=session.account_snapshot().map(|s|live_risk_reading(&root,&cfg,s)).transpose()?.flatten();let Some(current_risk)=current_risk else{continue};
     let id=format!("arcus-mm-{}-{}-{}",if is_buy{"bid"}else{"ask"},level+1,now_ns());
     let purpose=passive_purpose(q).unwrap();order_store.remember_intent(&id,if is_buy{q.quantity}else{-q.quantity})?;
      let receipt=match session.place_order(passive_order_request(id.clone(),is_buy,q,purpose),ActualRiskInput{daily_cash_pnl:Some(current_risk.daily_cash_pnl),pnl_is_authoritative:true}).await{Ok(v)=>v,Err(e)=>{order_store.sync(&session)?;stop_reason=format!("passive_order_rejected_or_unknown:{e}");break 'run}};account_dirty=true;order_store.acknowledge(&id,receipt.order_id.clone())?;order_store.sync(&session)?;
     *working=Some(WorkingQuote{client_id:id.clone(),price:q.price,quantity:q.quantity});last_quote_write[side_index]=Instant::now();submissions+=1;quote_cursor=(index+1)%12;
     let queue_ahead=book.levels(is_buy).into_iter().find(|(price,_)|*price==q.price).map(|(_,quantity)|quantity).unwrap_or(Decimal::ZERO);
     append_jsonl(&mut audit,&json!({"kind":"ALO_SUBMITTED","client_id":id,"order_id":receipt.order_id,"layer":level+1,"purpose":format!("{:?}",purpose),"phase":format!("{:?}",receipt.phase),"side":if is_buy{"BUY"}else{"SELL"},"price":q.price.to_string(),"quantity":q.quantity.to_string(),"queue_ahead_estimate":queue_ahead.to_string(),"expected_net_bps":q.expected_net_bps.map(|x|x.to_string()),"ev_status":if q.expected_net_bps.is_some(){"ESTIMATED"}else{"UNKNOWN"},"tif":"ALO","at_epoch_ns":now_ns()}))?;
     break
    }
   }else if channel=="trades"&&kind=="channel_data"{
    let rows=event.get("contents").and_then(|c|c.as_array().or_else(||c.get("trades").and_then(Value::as_array)));
    if let Some(rows)=rows{for row in rows{
     let received=now_ns();
     let mut resting_quotes=Vec::new();
     for (side_quotes,is_buy) in [(&working_bid,true),(&working_ask,false)]{
      for (level,slot) in side_quotes.iter().enumerate(){
       let Some(quote)=slot else{continue};
       let phase=session.ledger().exposures().find(|order|order.client_id==quote.client_id).map(|order|order.phase);
       resting_quotes.push(json!({"client_id":quote.client_id,"side":if is_buy{"BUY"}else{"SELL"},"layer":level+1,"price":quote.price.to_string(),"quantity":quote.quantity.to_string(),"phase":phase.map(|p|format!("{p:?}")),"confirmed_open":matches!(phase,Some(OrderPhase::Open|OrderPhase::PartiallyFilled))}));
      }
     }
     append_jsonl(&mut audit,&json!({"kind":"PUBLIC_TRADE","trade_id":row.get("tradeId"),"taker_order_id":row.get("takerOrderId"),"side":row.get("side"),"price":row.get("price"),"quantity":row.get("size"),"source_timestamp":row.get("timestamp"),"at_epoch_ns":received,"book_sequence":book.last_sequence(),"book_age_ms":if last_book_event_ns>0{Some(received.saturating_sub(last_book_event_ns)/1_000_000)}else{None},"best_bid":book.best_bid().map(|(p,q)|json!({"price":p.to_string(),"quantity":q.to_string()})),"best_ask":book.best_ask().map(|(p,q)|json!({"price":p.to_string(),"quantity":q.to_string()})),"account_fresh":session.account_is_fresh(),"ledger_reconciled":session.ledger().reconciled(),"resting_quotes":resting_quotes}))?;
     let source_ns=row.get("timestamp").and_then(Value::as_u64).and_then(tikr_arcus::micros_to_nanos);
     let fresh=source_ns.is_some_and(|ts|received>=ts&&received-ts<=1_000_000_000);
     if fresh{
      if let (Some(id),Some(side),Some(price),Some(quantity))=(row.get("tradeId").and_then(Value::as_str),row.get("side").and_then(Value::as_str),row.get("price").and_then(Value::as_str).and_then(|v|Decimal::from_str(v).ok()),row.get("size").and_then(Value::as_str).and_then(|v|Decimal::from_str(v).ok())){
       if !id.is_empty()&&observed_trade_ids.insert(id.to_owned()){
        recent_trade_ids.push_back(id.to_owned());if recent_trade_ids.len()>4096{if let Some(old)=recent_trade_ids.pop_front(){observed_trade_ids.remove(&old);}}
        if let Some(aggressor)=match side{"BUY"=>Some(AggressorSide::Buy),"SELL"=>Some(AggressorSide::Sell),_=>None}{opportunity.on_public_trade(received,aggressor,price,quantity);}
       }
      }
     }
     if let(Some(mid),Some(side))=(current_mid,row.get("side").and_then(Value::as_str)){
      let aggressor=match side{"BUY"=>Some(AggressorSide::Buy),"SELL"=>Some(AggressorSide::Sell),_=>None};
      if let Some(aggressor)=aggressor{
       let sweep=row.get("takerOrderId").and_then(Value::as_str).filter(|id|!id.is_empty()).or_else(||row.get("tradeId").and_then(Value::as_str));
       if let Some(id)=sweep.filter(|id|observed_taker_sweeps.insert((*id).to_owned())){
        recent_taker_sweeps.push_back(id.to_owned());
        if recent_taker_sweeps.len()>4096{if let Some(old)=recent_taker_sweeps.pop_front(){observed_taker_sweeps.remove(&old);}}
        features.on_trade(aggressor,mid);features.on_independent_trade_at(aggressor,mid,received);
       }
      }
     }
    }}
   }
  }
 }}
 Ok(())
}.await;
if let Err(e)=loop_result{stop_reason=format!("runtime_error:{e}");append_jsonl(&mut audit,&json!({"kind":"RUNTIME_ERROR","error":e.to_string(),"at_epoch_ns":now_ns(),"orders":"reconcile before restart"}))?;}
// Graceful end: cancel only this process' Arcus MM client IDs. The subaccount
// deadman's switch remains the independent fallback if this cleanup fails.
let cleanup_before=session.reconcile().await;
if cleanup_before.is_ok(){reconciliations+=1;order_store.sync(&session)?;}
let owned:Vec<String>=session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")||o.client_id.starts_with("arcus-exit-")).filter(|o|matches!(o.phase,OrderPhase::Open|OrderPhase::PartiallyFilled|OrderPhase::Unknown|OrderPhase::Acknowledged|OrderPhase::PendingNew)).map(|o|o.client_id.clone()).collect();
for id in &owned{if let Err(e)=session.cancel_order(id).await{append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_CANCEL_UNCONFIRMED","client_id":id,"error":e.to_string(),"exposure_retained":true,"at_epoch_ns":now_ns()}))?;}}
if !owned.is_empty(){
 let stop=TokioInstant::now()+Duration::from_secs(5);
 loop{
  match session.reconcile().await{
    Ok(_)=>{reconciliations+=1;order_store.sync(&session)?;},
    Err(e)=>{append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_RECONCILE_FAILED","error":e.to_string(),"at_epoch_ns":now_ns()}))?;break}
  }
  let still_open=session.ledger().exposures().any(|o|(o.client_id.starts_with("arcus-mm-")||o.client_id.starts_with("arcus-exit-"))&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected));
  if !still_open||TokioInstant::now()>=stop{break}
  tokio::time::sleep(Duration::from_millis(250)).await;
 }
}
// The user's stop request is flatten-then-stop: once owned entries are
// canceled, reduce confirmed residual inventory with bounded reduce-only IOC
// chunks and reconcile after every attempt. Never infer a fill from an ACK.
let stop_market=ArcusVenue::with_urls(&cfg.rest_base,&cfg.ws_url);let flatten_deadline=TokioInstant::now()+Duration::from_secs(10);
loop{
 if TokioInstant::now()>=flatten_deadline{break}
  let snapshot=match session.reconcile().await{Ok(v)=>{reconciliations+=1;order_store.sync(&session)?;v},Err(e)=>{append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FLATTEN_RECONCILE_FAILED","error":e.to_string(),"at_epoch_ns":now_ns()}))?;break}};
 if snapshot.net_position.is_zero(){break}
 if !session.ledger().reconciled(){append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FLATTEN_BLOCKED","reason":"order/position reconciliation is unresolved","at_epoch_ns":now_ns()}))?;break}
 if session.ledger().exposures().any(|o|o.client_id.starts_with("arcus-mm-")&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected)){
  append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FLATTEN_BLOCKED","reason":"entry quote may still fill; refusing to overlap close","at_epoch_ns":now_ns()}))?;break
 }
 if session.ledger().exposures().any(|o|o.client_id.starts_with("arcus-exit-")&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected)){
  tokio::time::sleep(Duration::from_millis(250)).await;continue
 }
 let market_book=match stop_market.snapshot(&btc_symbol(&cfg.market)).await{Ok(v)=>v,Err(e)=>{append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FLATTEN_NO_FRESH_BOOK","error":e.to_string(),"at_epoch_ns":now_ns()}))?;break}};
 let long=snapshot.net_position>Decimal::ZERO;let price=if long{market_book.bids.first().map(|l|l.price.0)}else{market_book.asks.first().map(|l|l.price.0)};
 let Some(price)=price.filter(|p|*p>Decimal::ZERO)else{break};
 let qty=((cfg.risk_limits.max_exit_notional/price).min(cfg.max_order_size).min(snapshot.net_position.abs())/cfg.step_size).floor()*cfg.step_size;
 if qty.is_zero(){append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FLATTEN_DUST","position":snapshot.net_position.to_string(),"quantity":qty.to_string(),"at_epoch_ns":now_ns()}))?;break}
 let id=format!("arcus-exit-s-{}",now_ns());let signed_qty=if long{-qty}else{qty};order_store.remember_intent(&id,signed_qty)?;
 let shutdown_request=OrderRequest{client_id:id.clone(),price,quantity:qty,is_buy:!long,reduce_only:true,purpose:OrderPurpose::ReduceOnlyExit,expected_net_bps:None,good_til_time_micros:now_ns()/1_000+35*24*60*60*1_000_000};
 let receipt=match session.place_order(shutdown_request,ActualRiskInput{daily_cash_pnl:None,pnl_is_authoritative:false}).await{Ok(v)=>v,Err(e)=>{order_store.sync(&session)?;append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FLATTEN_REJECTED","error":e.to_string(),"at_epoch_ns":now_ns()}))?;break}};
 order_store.acknowledge(&id,receipt.order_id.clone())?;order_store.sync(&session)?;submissions+=1;
 append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_REDUCE_ONLY_IOC_SUBMITTED","client_id":id,"side":if long{"SELL"}else{"BUY"},"quantity":qty.to_string(),"price":price.to_string(),"order_phase":format!("{:?}",receipt.phase),"at_epoch_ns":now_ns()}))?;
 tokio::time::sleep(Duration::from_millis(300)).await;
}
// The last reduce-only IOC can fill after its ACK. Give terminal REST state
// a short bounded window before deciding whether the deadman can disarm.
let final_deadline=TokioInstant::now()+Duration::from_secs(5);
let final_reconcile_confirmed=loop{
 match session.reconcile().await{
  Ok(_)=>{reconciliations+=1;order_store.sync(&session)?;},
  Err(e)=>{append_jsonl(&mut audit,&json!({"kind":"SHUTDOWN_FINAL_RECONCILE_FAILED","error":e.to_string(),"at_epoch_ns":now_ns()}))?;order_store.sync(&session)?;break false}
 }
 let unresolved=session.ledger().exposures().any(|o|(o.client_id.starts_with("arcus-mm-")||o.client_id.starts_with("arcus-exit-"))&&!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected));
 if !unresolved||TokioInstant::now()>=final_deadline{break true}
 tokio::time::sleep(Duration::from_millis(250)).await;
};
 let open_owned:Vec<_>=session.ledger().exposures().filter(|o|o.client_id.starts_with("arcus-mm-")||o.client_id.starts_with("arcus-exit-"))
  .filter(|o|!matches!(o.phase,OrderPhase::Canceled|OrderPhase::Filled|OrderPhase::Rejected)).collect();
 let remaining_owned_orders=open_owned.len();
 let unknown_order_count=open_owned.iter().filter(|o|matches!(o.phase,OrderPhase::Unknown)).count();
  let remaining_position_value=if final_reconcile_confirmed{session.ledger().net_position()}else{None};
 let final_position=remaining_position_value.map(|p|p.to_string());
  let shutdown_status=if !final_reconcile_confirmed{"STOPPED_ACCOUNT_STATE_UNKNOWN"}else if remaining_owned_orders>0{"STOPPED_WITH_UNCONFIRMED_ORDERS"}else if remaining_position_value.is_none(){"STOPPED_POSITION_UNKNOWN"}else if remaining_position_value.is_some_and(|p|!p.is_zero()){"POSITION_REMAINS"}else{"STOPPED_ORDERS_CLEARED_FLAT"};
  let final_risk=if final_reconcile_confirmed{session.account_snapshot().map(|s|live_risk_reading(&root,&cfg,s)).transpose()?.flatten()}else{None};
let no_account_orders=final_reconcile_confirmed&&remaining_owned_orders==0&&session.account_is_fresh()&&session.account_snapshot().is_some_and(|s|s.open_orders.is_empty());
let deadman_disarm_status=if no_account_orders{
 match session.clear_deadman().await{
  Ok(_)=>"ACKNOWLEDGED",
  Err(e)=>{append_jsonl(&mut audit,&json!({"kind":"DEADMAN_DISARM_FAILED","error":e.to_string(),"at_epoch_ns":now_ns()}))?;"FAILED"}
 }
}else{"RETAINED_FOR_UNRESOLVED_ACCOUNT_ORDERS"};
append_jsonl(&mut audit,&json!({"kind":"DEADMAN_DISARM","status":deadman_disarm_status,"at_epoch_ns":now_ns()}))?;
report=json!({"run_id":run,"status":shutdown_status,"reason":stop_reason,"pid":std::process::id(),"market":cfg.market,"duration_secs":duration_secs,"actual_duration_secs":now_ns().saturating_sub(started)/1_000_000_000,"started_at_epoch_ns":started,"ended_at_epoch_ns":now_ns(),"decisions":decisions,"signed_submissions":submissions,"sequence_gaps":gaps,"reconnects":reconnects,"reconciliations":reconciliations,"final_account_snapshot_confirmed":final_reconcile_confirmed,"remaining_owned_orders":remaining_owned_orders,"unknown_order_count":unknown_order_count,"remaining_position":final_position,"final_net_position":final_position,"last_known_position":session.ledger().net_position().map(|p|p.to_string()),"shutdown_position_action":"reduce-only IOC attempts on fresh BBO for up to 10 seconds; final account reconciliation determines whether flat; residuals remain explicitly reported","deadman_disarm_status":deadman_disarm_status,"authoritative_daily_cash_pnl":final_risk.as_ref().map(|r|json!({"value":r.daily_cash_pnl.to_string(),"source":r.source,"observed_at_epoch_ns":r.observed_at_epoch_ns})),"authoritative_daily_cash_pnl_status":if final_risk.is_some(){"ACCOUNT_EQUITY_RECONCILED"}else{"UNKNOWN"},"local_ledger_realized_cash_pnl":session.ledger().realized_cash_pnl().to_string(),"ledger_reconciled":session.ledger().reconciled(),"audit_file":audit_path,"deadman_refresh_interval_secs":30,"quote_write_min_interval_ms":quote_write_interval_ms,"network_writes":submissions});
  append_jsonl(&mut audit,&report)?;write_json(&health_path,&report)?;health_guard.active=false;println!("{}",serde_json::to_string_pretty(&report)?);Ok(())
}

#[derive(Clone)] struct OfflineHttp { calls:Arc<Mutex<Vec<HttpRequest>>>, position:Arc<Mutex<Decimal>>, open_orders:Arc<Mutex<Vec<Value>>>, fills:Arc<Mutex<Vec<Value>>> }
#[async_trait::async_trait] impl ArcusHttp for OfflineHttp {
 async fn execute(&self,request:HttpRequest)->std::result::Result<HttpResponse,String>{
  self.calls.lock().map_err(|e|e.to_string())?.push(request.clone());
  let body=match request.path.as_str(){
   "/v1/time"=>json!({"timeNs":now_ns().to_string()}),
   "/v1/account"=>json!({"equity":"10000","netDeposits":"9000"}),
   "/v1/positions"=>{let p=*self.position.lock().map_err(|e|e.to_string())?;if p.is_zero(){json!({"positions":{}})}else{json!({"positions":{"1":{"size":p.normalize().to_string(),"averageEntryPrice":"83950","markPrice":"83950","notional":(p*Decimal::from(83_950)).normalize().to_string()}}})}},
   "/v1/openOrders"=>json!({"orders":self.open_orders.lock().map_err(|e|e.to_string())?.clone()}),"/v1/fills"=>json!({"fills":self.fills.lock().map_err(|e|e.to_string())?.clone()}),_=>return Err(format!("unexpected mock GET {}",request.path))};
  Ok(HttpResponse{status:200,body})
 }
}
#[derive(Clone)] struct OfflineWs { calls:Arc<Mutex<Vec<(String,Value,String)>>> }
#[async_trait::async_trait] impl ArcusWsTransport for OfflineWs {
 async fn post(&self,method:&str,payload:Value,signed:&tikr_arcus::SignedEnvelope)->std::result::Result<Value,String>{
  self.calls.lock().map_err(|e|e.to_string())?.push((method.to_owned(),payload.clone(),signed.signature.clone()));
  Ok(json!({"method":method,"id":1,"status":202,"result":{"orderId":format!("mock-{method}"),"status":if method=="scheduleCancel"{"ARMED"}else{"ACK"}}}))
 }
 async fn subscribe(&self,_channel:&str,_id:&str,_extra:Value)->std::result::Result<(),String>{Ok(())}
 fn events(&self)->futures::stream::BoxStream<'static,Value>{Box::pin(futures::stream::empty())}
}
fn position_event(address:&str,size:&str)->Value{let p=d(size);json!({"type":"channel_data","channel":"positions","id":address,"accountIndex":0,"contents":{"marketId":1,"size":size,"averageEntryPrice":"83950","markPrice":"83950","notional":(p*Decimal::from(83_950)).normalize().to_string()}})}
fn order_event(address:&str,client:&str,status:&str)->Value{json!({"type":"channel_data","channel":"orders","id":address,"accountIndex":0,"market":"BTC-USD","contents":{"clientId":client,"status":status}})}
fn fill_event(address:&str,client:&str,trade:&str,side:&str,size:&str,price:&str,fee:&str)->Value{json!({"type":"channel_data","channel":"userFills","id":address,"accountIndex":0,"market":"BTC-USD","contents":{"clientId":client,"tradeId":trade,"side":side,"size":size,"price":price,"feePaid":fee,"timestamp":now_ns()/1000}})}
async fn mock_probe()->Result<()>{
 let address="0xabcdefabcdefabcdefabcdefabcdefabcdefabcd";let http_calls=Arc::new(Mutex::new(Vec::new()));let ws_calls=Arc::new(Mutex::new(Vec::new()));let position=Arc::new(Mutex::new(Decimal::ZERO));let open_orders=Arc::new(Mutex::new(Vec::new()));let fills=Arc::new(Mutex::new(Vec::new()));
 let config=ArcusAuthConfig{rest_base:"https://unit.invalid".into(),ws_url:"wss://unit.invalid/v1/ws".into(),address:address.into(),account_index:0,market:"BTC-USD".into(),market_id:1,tick_size:d("0.1"),step_size:d("0.0001"),max_order_size:d("0.01"),research_maker_fee_bps:Some(Decimal::ZERO),research_taker_fee_bps:Some(d("2.25")),risk_limits:RiskLimits{max_quote_notional:d("50"),max_inventory_notional:d("500"),max_daily_loss:d("5"),max_probe_notional:d("10"),max_probe_daily_loss:d("2"),max_exit_notional:d("20"),probe_costs_budgeted:true,account_fees_confirmed:false,reconciled:false,live_authorized:true}};
 let mut session=AuthArcusSession::new(config.clone(),ArcusSigner::from_seed_hex(&"00".repeat(32))?,OfflineHttp{calls:http_calls.clone(),position:position.clone(),open_orders:open_orders.clone(),fills:fills.clone()})?;
 session.set_ws_transport(Arc::new(OfflineWs{calls:ws_calls.clone()}));session.reconcile().await?;
 session.set_account_fee_snapshot(AccountFeeSnapshot{account_address:address.into(),account_index:0,market_id:1,maker_fee_bps:Decimal::ZERO,taker_fee_bps:d("2.25"),observed_at_epoch_ns:now_ns(),source:"mock://account-specific-fee-endpoint".into()})?;
 let deadman=session.arm_deadman(now_ns()/1_000+60_000_000).await?;
 let raw_snapshot=json!({"type":"subscribed","contents":{"lastSequenceId":100,"bids":[["83949.9","0.8"],["83949.8","0.6"],["83949.7","0.5"]],"asks":[["83950","0.3"],["83950.1","0.5"],["83950.2","0.6"]]}});
 let mut book=BookState::default();book.apply(&raw_snapshot)?;
 let mut features=RollingFeatures::default();features.on_mid(d("83949.95"));features.on_mid(d("83949.9"));features.on_trade(AggressorSide::Sell,d("83949.9"));features.on_mid(d("83949.8"));features.on_trade(AggressorSide::Buy,d("83949.8"));features.on_mid(d("83949.9"));
 let mut strat=policy(d("0.1"),d("0.0001"),d("5"),d("25"),d("500"),d("5"),d("0.8"),d("0.1"));strat.step_size=d("0.0001");
 let input=market_input(&book,session.ledger().net_position(),session.ledger().possible_bids(),session.ledger().possible_asks(),Some(d("83949.95")),features.volatility_bps(),features.bid_markout_bps(),features.ask_markout_bps()).context("mock market did not produce causal features")?;
 let reduction_http_calls=Arc::new(Mutex::new(Vec::new()));let reduction_ws_calls=Arc::new(Mutex::new(Vec::new()));let reduction_position=Arc::new(Mutex::new(d("0.0001")));
 let mut reduction_session=AuthArcusSession::new(config.clone(),ArcusSigner::from_seed_hex(&"00".repeat(32))?,OfflineHttp{calls:reduction_http_calls,position:reduction_position,open_orders:Arc::new(Mutex::new(Vec::new())),fills:Arc::new(Mutex::new(Vec::new()))})?;
 reduction_session.set_ws_transport(Arc::new(OfflineWs{calls:reduction_ws_calls.clone()}));reduction_session.reconcile().await?;
 reduction_session.set_account_fee_snapshot(AccountFeeSnapshot{account_address:address.into(),account_index:0,market_id:1,maker_fee_bps:Decimal::ZERO,taker_fee_bps:d("2.25"),observed_at_epoch_ns:now_ns(),source:"mock://account-specific-fee-endpoint".into()})?;
 reduction_session.arm_deadman(now_ns()/1_000+60_000_000).await?;
 let reduction_input=market_input(&book,reduction_session.ledger().net_position(),reduction_session.ledger().possible_bids(),reduction_session.ledger().possible_asks(),Some(d("83949.95")),features.volatility_bps(),features.bid_markout_bps(),features.ask_markout_bps()).context("inventory scenario did not produce market input")?;
 let reduction_decision=strat.quote(&reduction_input);let reduction_quote=reduction_decision.ask.as_ref().filter(|q|q.inventory_reduction_candidate&&q.expected_net_bps.is_some_and(|v|v>Decimal::ZERO)).context("positive-fair-EV inventory-reducing ALO was not available in mock scenario")?;
 let reduction_receipt=reduction_session.place_order(OrderRequest{client_id:"mock-reduce-inventory".into(),price:reduction_quote.price,quantity:reduction_quote.quantity,is_buy:false,reduce_only:false,purpose:OrderPurpose::ProfitQuote,expected_net_bps:reduction_quote.expected_net_bps,good_til_time_micros:now_ns()/1_000+35*24*60*60*1_000_000},ActualRiskInput{daily_cash_pnl:Some(Decimal::ZERO),pnl_is_authoritative:true}).await?;
 let reduction_rpc=reduction_ws_calls.lock().map_err(|e|anyhow!(e.to_string()))?.iter().find(|x|x.0=="placeOrder").map(|x|x.1.clone()).context("inventory-reducing ALO RPC missing")?;
 if reduction_rpc.get("timeInForce").and_then(Value::as_str)!=Some("ALO")||reduction_rpc.get("reduceOnly").and_then(Value::as_bool)!=Some(false){return Err(anyhow!("ordinary positive-EV inventory-reducing quote did not use non-reduceOnly ALO"))}
 let quote=strat.quote(&input);let (is_buy,side)=if let Some(q)=quote.bid.as_ref().filter(|q|q.expected_net_bps.is_some_and(|v|v>Decimal::ZERO)){(true,q)}else if let Some(q)=quote.ask.as_ref().filter(|q|q.expected_net_bps.is_some_and(|v|v>Decimal::ZERO)){(false,q)}else{return Err(anyhow!("mock strategy produced no positive fair-value edge"))};
 let client="mock-mm-1";let request=passive_order_request(client.into(),is_buy,side,OrderPurpose::ProfitQuote);
 let risk=ActualRiskInput{daily_cash_pnl:Some(Decimal::ZERO),pnl_is_authoritative:true};let quote_receipt=session.place_order(request,risk.clone()).await?;*open_orders.lock().map_err(|e|anyhow!(e.to_string()))?=vec![json!({"orderId":"mock-order-1","clientId":client,"marketId":1,"side":if is_buy{"BUY"}else{"SELL"},"remainingSize":side.quantity.to_string()})];
 session.apply_account_event(&order_event(address,client,"OPEN"))?;let fill=fill_event(address,client,"mock-trade-1",if is_buy{"BUY"}else{"SELL"},"0.0001",&side.price.to_string(),"0.01");
 session.apply_account_event(&order_event(address,client,"PARTIALLY_FILLED"))?;session.apply_account_event(&fill)?;features.on_account_fill("mock-trade-1",is_buy,side.price,now_ns());let pos_after_fill=if is_buy{d("0.0001")}else{d("-0.0001")};*position.lock().map_err(|e|anyhow!(e.to_string()))?=pos_after_fill;*open_orders.lock().map_err(|e|anyhow!(e.to_string()))?=vec![json!({"orderId":"mock-order-1","clientId":client,"marketId":1,"side":if is_buy{"BUY"}else{"SELL"},"remainingSize":(side.quantity-d("0.0001")).to_string()})];*fills.lock().map_err(|e|anyhow!(e.to_string()))?=vec![json!({"tradeId":"mock-trade-1","clientId":client,"marketId":1,"side":if is_buy{"BUY"}else{"SELL"},"size":"0.0001","price":side.price.to_string(),"feePaid":"0.01","timestamp":now_ns()/1_000})];session.apply_account_event(&position_event(address,&pos_after_fill.to_string()))?;session.reconcile().await?;features.on_mid_at(d("83950.1"),now_ns()+1_000_000_000);let before_duplicate=session.ledger().net_position();session.apply_account_event(&fill)?;let duplicate_deduped=session.ledger().net_position()==before_duplicate;
 session.reconcile().await?;session.cancel_order(client).await?;session.apply_account_event(&order_event(address,client,"CANCELED"))?;open_orders.lock().map_err(|e|anyhow!(e.to_string()))?.clear();session.reconcile().await?;
 let net=session.ledger().net_position().context("mock authoritative position missing")?;let mut exits=PositionExitState::default();let exit=exits.evaluate(&PositionExitPolicy{take_profit_bps:d("5"),stop_loss_bps:d("50"),trailing_drawdown_bps:d("20"),timeout_ms:60_000},net,d("83950"),if net>Decimal::ZERO{d("84010")}else{d("83890")},1_000).context("mock exit trigger did not fire")?;
 let exit_price=if exit.side==tikr_core::Side::Ask{d("83949.9")}else{d("83950")};
 let exit_receipt=session.place_order(OrderRequest{client_id:"mock-exit-1".into(),price:exit_price,quantity:exit.quantity,is_buy:exit.side==tikr_core::Side::Bid,reduce_only:true,purpose:OrderPurpose::ReduceOnlyExit,expected_net_bps:None,good_til_time_micros:now_ns()/1_000+35*24*60*60*1_000_000},ActualRiskInput{daily_cash_pnl:Some(d("-6")),pnl_is_authoritative:true}).await?;
 session.apply_account_event(&order_event(address,"mock-exit-1","OPEN"))?;let exit_fill=fill_event(address,"mock-exit-1","mock-trade-exit",if exit.side==tikr_core::Side::Bid{"BUY"}else{"SELL"},&exit.quantity.to_string(),&exit_price.to_string(),"0.02");session.apply_account_event(&exit_fill)?;session.apply_account_event(&order_event(address,"mock-exit-1","FILLED"))?;*position.lock().map_err(|e|anyhow!(e.to_string()))?=Decimal::ZERO;open_orders.lock().map_err(|e|anyhow!(e.to_string()))?.clear();*fills.lock().map_err(|e|anyhow!(e.to_string()))?=vec![json!({"tradeId":"mock-trade-exit","clientId":"mock-exit-1","marketId":1,"side":if exit.side==tikr_core::Side::Bid{"BUY"}else{"SELL"},"size":exit.quantity.to_string(),"price":exit_price.to_string(),"feePaid":"0.02","timestamp":now_ns()/1_000})];session.apply_account_event(&position_event(address,"0"))?;let realized_mock_cash_pnl=session.ledger().realized_cash_pnl();let reconciled=session.reconcile().await?;
 let calls=ws_calls.lock().map_err(|e|anyhow!(e.to_string()))?;let methods:Vec<_>=calls.iter().map(|x|x.0.clone()).collect();let report=json!({"status":"OFFLINE_MOCK_PIPELINE_PASSED","network":"mock transports only; no public socket or order endpoint called","steps":{"market_snapshot_sequence":book.last_sequence(),"causal_volatility_samples":features.return_samples(),"bid_markout_samples":features.bid_markout_samples(),"ask_markout_samples":features.ask_markout_samples(),"own_fill_markout":{"horizon_ms":1000,"bid_samples":features.own_bid_markout_samples(),"ask_samples":features.own_ask_markout_samples(),"bid_bps":features.bid_markout_bps().map(|v|v.to_string()),"ask_bps":features.ask_markout_bps().map(|v|v.to_string()),"provenance":"mock userFills + first book mid after 1s"},"inventory_reducing_alo":{"position_btc":"0.0001","side":"SELL","inventory_reduction_candidate":reduction_quote.inventory_reduction_candidate,"positive_fair_net_bps":reduction_quote.expected_net_bps.map(|v|v.to_string()),"time_in_force":reduction_rpc["timeInForce"],"reduce_only":reduction_rpc["reduceOnly"],"ack":format!("{:?}",reduction_receipt.phase)},"authoritative_initial_position":"0 (mock REST)","deadman_armed":deadman["status"],"decision":{"fair":quote.fair_price.to_string(),"bid":quote.bid.as_ref().map(quote_side_json),"ask":quote.ask.as_ref().map(quote_side_json)},"place_ack":format!("{:?}",quote_receipt.phase),"partial_fill_deduped":duplicate_deduped,"position_after_partial":pos_after_fill.to_string(),"exit":{"reason":format!("{:?}",exit.reason),"side":format!("{:?}",exit.side),"quantity":exit.quantity.to_string(),"reduce_only":exit.reduce_only,"ack":format!("{:?}",exit_receipt.phase)},"reconciled_net_position":reconciled.net_position.to_string(),"mock_rpc_methods":methods,"realized_mock_cash_pnl_before_final_reconcile":realized_mock_cash_pnl.to_string()}});
 println!("{}",serde_json::to_string_pretty(&report)?);Ok(())
}
#[derive(Default)]
struct ReplayMetrics { bid_count:u64,ask_count:u64,bid_by_level:[u64;3],ask_by_level:[u64;3],bid_net:Vec<Decimal>,ask_net:Vec<Decimal>,bid_price:Vec<Decimal>,ask_price:Vec<Decimal>,bid_qty:Vec<Decimal>,ask_qty:Vec<Decimal>,bid_blocks:HashMap<String,u64>,ask_blocks:HashMap<String,u64> }
struct ReplayCase { name:String, policy:AdaptiveMm, metrics:ReplayMetrics, provenance:&'static str }
fn record_replay(m:&mut ReplayMetrics,q:&tikr_arcus::QuoteDecision,bids:&[Option<tikr_arcus::SideQuote>;3],asks:&[Option<tikr_arcus::SideQuote>;3]){
 for (is_buy,levels,block) in [(true,bids,&q.bid_block),(false,asks,&q.ask_block)]{
  let mut any=false;
  for (index,maybe) in levels.iter().enumerate(){let Some(side)=maybe else{continue};any=true;
   if let Some(edge)=side.expected_net_bps.filter(|x|*x>Decimal::ZERO){if is_buy{m.bid_count+=1;m.bid_by_level[index]+=1;m.bid_net.push(edge);m.bid_price.push(side.price);m.bid_qty.push(side.quantity)}else{m.ask_count+=1;m.ask_by_level[index]+=1;m.ask_net.push(edge);m.ask_price.push(side.price);m.ask_qty.push(side.quantity)}}
   else{let reason=if side.expected_net_bps.is_none(){"fill probability UNKNOWN; research probe only"}else{"inventory-risk candidate has non-positive fair-value EV"};if is_buy{*m.bid_blocks.entry(reason.into()).or_default()+=1}else{*m.ask_blocks.entry(reason.into()).or_default()+=1}}
  }
  if !any{if let Some(reason)=block{if is_buy{*m.bid_blocks.entry(reason.clone()).or_default()+=1}else{*m.ask_blocks.entry(reason.clone()).or_default()+=1}}}
 }
}
fn avg(v:&[Decimal])->Option<Decimal>{if v.is_empty(){None}else{Some(v.iter().copied().sum::<Decimal>()/Decimal::from(v.len()))}}
fn replay(path:&Path,fill_probability:f64,position_btc:f64,tick:Decimal,step:Decimal,min_notional:Decimal,quote_notional:Decimal,inventory_cap:Decimal)->Result<()>{
 let f=File::open(path).with_context(||format!("open {}",path.display()))?;let r=BufReader::new(f);let mut book=BookState::default();let mut frames=0u64;let mut snaps=0u64;let mut deltas=0u64;let mut gaps=0u64;let mut gap_recoveries=0u64;let mut awaiting_snapshot=false;let mut trades=0u64;let mut unique=HashSet::new();let mut sweeps=HashSet::new();let mut seen_sweeps=HashSet::new();let mut features=RollingFeatures::default();let mut current_mid=None;let mut decisions=0u64;
 let base=policy(tick,step,min_notional,quote_notional,inventory_cap,d("10"),d(&fill_probability.to_string()),Decimal::new(1,1));
 let mut cases=vec![ReplayCase{name:"public_base_exit_0pct".into(),policy:base.clone(),metrics:ReplayMetrics::default(),provenance:"public fee table + assumed 0% taker exit"},ReplayCase{name:"public_base_exit_10pct".into(),policy:base.clone(),metrics:ReplayMetrics::default(),provenance:"public fee table + assumed 10% taker exit"},ReplayCase{name:"public_conservative_exit_100pct".into(),policy:base.clone(),metrics:ReplayMetrics::default(),provenance:"public fee table + assumed 100% taker exit"},ReplayCase{name:"maker_fee_5bp_stress".into(),policy:base.clone(),metrics:ReplayMetrics::default(),provenance:"synthetic maker-fee stress; not a venue tier"},ReplayCase{name:"100pct_taker_slippage_5bp_stress".into(),policy:base.clone(),metrics:ReplayMetrics::default(),provenance:"synthetic full-taker exit + 5bp slippage stress"}];
 cases[0].policy.costs.taker_exit_probability=Decimal::ZERO;cases[1].policy.costs.taker_exit_probability=Decimal::new(1,1);cases[2].policy.costs.taker_exit_probability=Decimal::ONE;cases[3].policy.costs.maker_fee_bps=d("5");cases[3].policy.costs.fee_provenance=FeeProvenance::StressAssumption;cases[4].policy.costs.taker_exit_probability=Decimal::ONE;cases[4].policy.costs.exit_slippage_bps=d("5");cases[4].policy.costs.fee_provenance=FeeProvenance::StressAssumption;
 let pos=Decimal::from_str(&position_btc.to_string())?;
 for line in r.lines(){let line=line?;if line.trim().is_empty(){continue}let row:Value=serde_json::from_str(&line)?;frames+=1;
  if row.get("type").and_then(Value::as_str)==Some("book") {
   let raw=json!({"type":"subscribed","contents":{"lastSequenceId":frames,"bids":row.get("bids").cloned().unwrap_or(Value::Null),"asks":row.get("asks").cloned().unwrap_or(Value::Null)}});
   book.apply(&raw).map_err(|e|anyhow!("normalized snapshot parse error at frame {frames}: {e}"))?;snaps+=1;
   if let(Some(b),Some(a))=(book.best_bid(),book.best_ask()){let mid=(b.0+a.0)/Decimal::from(2);let prior_mid=current_mid;current_mid=Some(mid);features.on_mid_at(mid,row.get("received_at_epoch_ns").and_then(Value::as_u64).unwrap_or(0));if let Some(inp)=market_input(&book,Some(pos),Decimal::ZERO,Decimal::ZERO,prior_mid,features.volatility_1s_bps(),features.bid_markout_bps(),features.ask_markout_bps()){decisions+=1;for c in &mut cases{let q=c.policy.quote(&inp);let bids=quote_ladder(q.bid.as_ref(),true,c.policy.tick_size,c.policy.step_size,c.policy.min_quantity,c.policy.min_notional);let asks=quote_ladder(q.ask.as_ref(),false,c.policy.tick_size,c.policy.step_size,c.policy.min_quantity,c.policy.min_notional);record_replay(&mut c.metrics,&q,&bids,&asks)}}}
   continue
  }
  if row.get("type").and_then(Value::as_str)==Some("trade") {trades+=1;let id=row.get("trade_id").and_then(Value::as_str).unwrap_or("");if !id.is_empty(){unique.insert(id.to_owned());}if let(Some(mid),Some(side))=(current_mid,row.get("side").and_then(Value::as_str)){match side{"BUY"=>features.on_trade(AggressorSide::Buy,mid),"SELL"=>features.on_trade(AggressorSide::Sell,mid),_=>{}}}continue}
  let Some(raw)=row.get("raw")else{continue};let channel=raw.get("channel").and_then(Value::as_str).unwrap_or("");let kind=raw.get("type").and_then(Value::as_str).unwrap_or("");
  if channel=="l2OrderbookUpdates"&&(kind=="subscribed"||kind=="channel_data"){
   if awaiting_snapshot&&kind!="subscribed"{continue}
   match book.apply(raw){Ok(BookUpdate::Snapshot{..})=>{snaps+=1;if awaiting_snapshot{gap_recoveries+=1;awaiting_snapshot=false;features=RollingFeatures::default();current_mid=None;}},Ok(BookUpdate::Delta{..})=>deltas+=1,Ok(BookUpdate::Duplicate{..})=>{},Err(tikr_arcus::SequenceError::Gap{..})=>{gaps+=1;awaiting_snapshot=true;continue},Err(_)=>{gaps+=1;awaiting_snapshot=true;continue}}
   if let(Some(b),Some(a))=(book.best_bid(),book.best_ask()){
    let mid=(b.0+a.0)/Decimal::from(2);let prior_mid=current_mid;current_mid=Some(mid);features.on_mid_at(mid,row.get("received_at_epoch_ns").and_then(Value::as_u64).unwrap_or(0));
    if let Some(inp)=market_input(&book,Some(pos),Decimal::ZERO,Decimal::ZERO,prior_mid,features.volatility_1s_bps(),features.bid_markout_bps(),features.ask_markout_bps()){
     decisions+=1;for c in &mut cases{let q=c.policy.quote(&inp);let bids=quote_ladder(q.bid.as_ref(),true,c.policy.tick_size,c.policy.step_size,c.policy.min_quantity,c.policy.min_notional);let asks=quote_ladder(q.ask.as_ref(),false,c.policy.tick_size,c.policy.step_size,c.policy.min_quantity,c.policy.min_notional);record_replay(&mut c.metrics,&q,&bids,&asks)}
    }
   }
  }else if channel=="trades"&&!awaiting_snapshot{
   if let Some(rows)=raw.get("contents").and_then(Value::as_array){for t in rows{trades+=1;let id=t.get("tradeId").and_then(Value::as_str).unwrap_or("");if !id.is_empty(){unique.insert(id.to_owned());}let taker=t.get("takerOrderId").and_then(Value::as_str).unwrap_or("");if !taker.is_empty(){sweeps.insert(taker.to_owned());if seen_sweeps.insert(taker.to_owned()){if let(Some(mid),Some(side))=(current_mid,t.get("side").and_then(Value::as_str)){match side{"BUY"=>features.on_trade(AggressorSide::Buy,mid),"SELL"=>features.on_trade(AggressorSide::Sell,mid),_=>{}}}}}}}
  }
 }
 if snaps==0||decisions==0{return Err(anyhow!("replay contained no supported book decisions; refusing empty success"))}
 let fee_sensitivity:Vec<Value>=cases.iter().map(|c|json!({"scenario":c.name,"provenance":c.provenance,"fee_model":{"maker_fee_bps":c.policy.costs.maker_fee_bps.to_string(),"taker_exit_fee_bps":c.policy.costs.taker_exit_fee_bps.to_string(),"taker_exit_probability":c.policy.costs.taker_exit_probability.to_string(),"exit_slippage_bps":c.policy.costs.exit_slippage_bps.to_string()},"positive_ev_quote_candidates_bid":c.metrics.bid_count,"positive_ev_quote_candidates_ask":c.metrics.ask_count,"bid_candidates_by_level":c.metrics.bid_by_level,"ask_candidates_by_level":c.metrics.ask_by_level,"mean_bid_net_bps":avg(&c.metrics.bid_net),"mean_ask_net_bps":avg(&c.metrics.ask_net),"mean_bid_price":avg(&c.metrics.bid_price),"mean_ask_price":avg(&c.metrics.ask_price),"mean_bid_qty":avg(&c.metrics.bid_qty),"mean_ask_qty":avg(&c.metrics.ask_qty),"bid_block_reasons":c.metrics.bid_blocks,"ask_block_reasons":c.metrics.ask_blocks,"fills_or_profit_measured":false})).collect();
 let report=json!({"status":if awaiting_snapshot{"PAUSED_AWAITING_RESNAPSHOT"}else{"CAUSAL_MARKET_REPLAY_COMPLETE"},"input":path,"frames":frames,"snapshots":snaps,"contiguous_deltas":deltas,"sequence_gaps":gaps,"resnapshot_recoveries":gap_recoveries,"public_trade_pairings":trades,"unique_trade_ids":unique.len(),"independent_taker_sweeps":sweeps.len(),"policy":"Arcus AdaptiveMm shared with shadow; decisions only after observed book updates and resnapshot after gaps","policy_version":"adaptive-mm-v2-timed-volatility","parameters":{"tick":tick.to_string(),"min_qty":step.to_string(),"min_notional":min_notional.to_string(),"base_quote_notional":quote_notional.to_string(),"quote_levels":3,"quote_allocation":"50/30/20","quote_offsets_ticks":[0,2,4],"base_quote_notional_is_per_side":true,"inventory_cap":inventory_cap.to_string(),"inventory_skew_k":"2","cost_floor":"public fees + expected exit fee/slippage + required edge","volatility":"one-second mid-return standard deviation in bps/sqrt(second); 60s warmup, 600s window, 5s refresh","markout":"causal public aggressor-flow proxy, not own fill markout"},"assumptions":{"simulated_position_btc":pos.to_string(),"position_provenance":"explicit replay input; not account position","fill_probability":fill_probability,"queue":"caller-supplied scenario assumption; default 0 blocks all fills; public data does not identify our queue position","fees":"scenario assumptions; account fees are not inferred","pnl":"not inferred from public trades; no own fills are simulated"},"feature_samples":{"volatility_1s_returns":features.volatility_1s_samples(),"bid_flow_markouts":features.bid_markout_samples(),"ask_flow_markouts":features.ask_markout_samples()},"policy_decisions":{"book_events":decisions,"fee_sensitivity_recomputed":fee_sensitivity},"profitability":"not proven"});
 println!("{}",serde_json::to_string_pretty(&report)?);Ok(())
}
#[tokio::main]
async fn main()->Result<()>{
 let cli=Cli::parse();
 match cli.command {
  Command::Collect{market,duration_secs}=>collect(&market,duration_secs).await?,
  Command::Check{market}=>check(&market).await?,
  Command::Scenario=>simulation()?,
  Command::Probe=>probe()?,
  Command::Preflight=>authenticated_preflight().await?,
  Command::ReconcileState=>reconcile_persisted_state().await?,
  Command::Flatten=>flatten_market().await?,
  Command::MockProbe=>mock_probe().await?,
  Command::Scale{evidence_file,current_cap,hard_cap,max_window_drawdown}=>scale(&evidence_file,current_cap,hard_cap,max_window_drawdown)?,
  Command::Live{duration_secs}=>controlled_run(duration_secs).await?,
  Command::Replay{raw_file,fill_probability,position_btc,tick_size,step_size,min_notional,quote_notional,inventory_cap_notional}=>replay(&raw_file,fill_probability,position_btc,tick_size,step_size,min_notional,quote_notional,inventory_cap_notional)?,
  Command::Shadow{market,duration_secs}=>shadow(&market,duration_secs).await?,
 }
 Ok(())
}

#[cfg(test)]
mod tests{
 use super::*;
 #[test]
 fn three_level_ladder_splits_size_and_moves_outward(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let quote=tikr_arcus::SideQuote{price:d("100"),quantity:d("1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let levels=quote_ladder(Some(&quote),true,d("0.01"),d("0.01"),d("0.01"),d("1"));
  let prices:Vec<_>=levels.iter().filter_map(|q|q.as_ref().map(|v|v.price)).collect();
  let sizes:Vec<_>=levels.iter().filter_map(|q|q.as_ref().map(|v|v.quantity)).collect();
  assert_eq!(prices,vec![d("100"),d("99.98"),d("99.96")]);
  assert_eq!(sizes,vec![d("0.5"),d("0.3"),d("0.2")]);
  assert_eq!(sizes.iter().copied().sum::<Decimal>(),quote.quantity);
  let asks=quote_ladder(Some(&quote),false,d("0.01"),d("0.01"),d("0.01"),d("1"));
  assert_eq!(asks.iter().filter_map(|q|q.as_ref().map(|v|v.price)).collect::<Vec<_>>(),vec![d("100"),d("100.02"),d("100.04")]);
 }
 #[test]
 fn small_probe_uses_feasible_levels_instead_of_silently_dropping_all_quotes(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let quote=tikr_arcus::SideQuote{price:d("83916.9"),quantity:d("0.0002"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let levels=quote_ladder(Some(&quote),true,d("0.1"),d("0.0001"),d("0.0001"),d("5"));
  assert_eq!(levels.iter().flatten().count(),2);
  assert_eq!(levels.iter().flatten().map(|q|q.quantity).sum::<Decimal>(),quote.quantity);
  assert!(levels.iter().flatten().all(|q|q.price*q.quantity>=d("5")));
 }
 #[test]
 fn three_level_ladder_rebalances_to_arcus_minimums(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let hype=tikr_arcus::SideQuote{price:d("89"),quantity:d("0.337078"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let levels=quote_ladder(Some(&hype),true,d("0.001"),d("0.000001"),d("0.1"),d("5"));
  let quotes:Vec<_>=levels.into_iter().flatten().collect();
  assert_eq!(quotes.len(),3);
  assert!(quotes.iter().all(|q|q.quantity>=d("0.1")&&q.price*q.quantity>=d("5")));
  assert!(quotes.iter().map(|q|q.quantity).sum::<Decimal>()<=hype.quantity);
  let sol=tikr_arcus::SideQuote{price:d("122"),quantity:d("0.204918"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let levels=quote_ladder(Some(&sol),true,d("0.001"),d("0.000001"),d("0.01"),d("5"));
  let quotes:Vec<_>=levels.into_iter().flatten().collect();
  assert_eq!(quotes.len(),3);
  assert!(quotes.iter().all(|q|q.quantity>=d("0.01")&&q.price*q.quantity>=d("5")));
  assert!(quotes.iter().map(|q|q.quantity).sum::<Decimal>()<=sol.quantity);
 }
 #[test]
 fn hype_three_levels_keep_each_probe_under_25_usd(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let quote=tikr_arcus::SideQuote{price:d("89"),quantity:d("0.337078"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let mut levels=quote_ladder(Some(&quote),false,d("0.001"),d("0.000001"),d("0.1"),d("5"));
  cap_probe_layers(&mut levels,d("25"),d("30"),d("0.000001"),d("0.1"),d("5"));
  assert_eq!(levels.iter().flatten().count(),3);
  assert!(levels.iter().flatten().all(|q|q.price*q.quantity<=d("25")&&q.quantity>=d("0.1")));
  assert!(levels.iter().flatten().map(|q|q.price*q.quantity).sum::<Decimal>()<=d("30"));
 }
 #[test]
 fn stale_book_age_is_measured_in_ms_and_missing_timestamp_stays_unknown(){
  assert_eq!(source_age_ms(Some(1_000_000),2_500_000_000),Some(1_500));
  assert_eq!(source_age_ms(None,2_500_000_000),None);
  assert!(source_age_admissible(None));
  assert!(source_age_admissible(Some(8_600)));
  assert!(!source_age_admissible(Some(10_001)));
 }
 #[test]
 fn crossed_book_requires_a_new_snapshot_before_quoting(){
  let mut book=BookState::default();
  book.apply(&json!({"type":"subscribed","contents":{"lastSequenceId":1,"bids":[["100","1"]],"asks":[["100","1"]]}})).unwrap();
  assert!(crossed_book(&book));
  book.apply(&json!({"type":"channel_data","contents":{"lastSequenceId":2,"bids":[],"asks":[["100","0"],["101","1"]]}})).unwrap();
  assert!(!crossed_book(&book));
 }
 #[test]
 fn retry_after_is_bounded_and_only_applies_to_http_429(){
  let limited=tikr_arcus::AuthError::Http{status:429,body:json!({"retryAfterMs":1200}).to_string()};
  assert_eq!(rate_limit_delay_ms(&limited),Some(5_000));
  let other=tikr_arcus::AuthError::Http{status:500,body:"{}".into()};
  assert_eq!(rate_limit_delay_ms(&other),None);
 }
 #[test]
 fn inventory_reducing_sell_gets_write_priority_over_resting_bid(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let sell=tikr_arcus::SideQuote{price:d("122.5"),quantity:d("0.1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:true};
  let bids=[Some(WorkingQuote{client_id:"bid".into(),price:d("122"),quantity:d("0.1")}),None,None];
  let asks=std::array::from_fn(|_|None);
  let bid_layers=std::array::from_fn(|_|None);
  let ask_layers=[Some(sell.clone()),Some(sell),None];
  let order=quote_write_schedule(0,Some(d("0.1")),&bids,&asks,&bid_layers,&ask_layers,false);
  assert_eq!(order[0],9);
  assert_eq!(order.len(),12);
  let one_ask=[Some(WorkingQuote{client_id:"ask".into(),price:d("122.5"),quantity:d("0.1")}),None,None];
  assert_eq!(quote_write_schedule(0,Some(d("0.1")),&bids,&one_ask,&bid_layers,&ask_layers,false)[0],10);
  assert_eq!(quote_write_schedule(7,Some(Decimal::ZERO),&bids,&asks,&bid_layers,&ask_layers,false)[0],7);
 }
 #[test]
 fn stale_quote_cancellation_only_targets_more_aggressive_prices(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let target=tikr_arcus::SideQuote{price:d("122.400"),quantity:d("0.1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let tick=d("0.001");
  assert!(stale_quote_requires_cancel(true,d("122.479"),Some(&target),tick));
  assert!(!stale_quote_requires_cancel(true,d("122.410"),Some(&target),tick));
  assert!(!stale_quote_requires_cancel(true,d("122.399"),Some(&target),tick));
  assert!(stale_quote_requires_cancel(false,d("122.350"),Some(&target),tick));
  assert!(!stale_quote_requires_cancel(false,d("122.390"),Some(&target),tick));
  assert!(!stale_quote_requires_cancel(false,d("122.401"),Some(&target),tick));
  assert!(stale_quote_requires_cancel(true,d("122.400"),None,tick));
  assert!(!cancel_retry_ready(Some(&Instant::now())));
  assert!(cancel_retry_ready(Some(&(Instant::now()-Duration::from_secs(3)))));
 }
 #[test]
 fn passive_inventory_target_uses_confirmed_entry_and_never_claims_ev(){
  let d=|s:&str|Decimal::from_str(s).unwrap();
  let mut sell=tikr_arcus::SideQuote{price:d("99.9"),quantity:d("0.25"),expected_net_bps:Some(d("1")),size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:true};
  passive_inventory_target(&mut sell,d("0.25"),d("100"),d("99.8"),d("99.9"),d("0.01"),Decimal::ZERO,d("1"));
  assert_eq!(sell.price,d("100.01"));assert_eq!(sell.quantity,d("0.25"));assert_eq!(sell.expected_net_bps,None);assert_eq!(passive_purpose(&sell),Some(OrderPurpose::PassiveInventoryExit));
  let mut buy=tikr_arcus::SideQuote{price:d("100.1"),quantity:d("0.25"),expected_net_bps:Some(d("1")),size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:true};
  passive_inventory_target(&mut buy,d("-0.25"),d("100"),d("100.1"),d("100.2"),d("0.01"),Decimal::ZERO,d("1"));
  assert_eq!(buy.price,d("99.99"));assert_eq!(buy.expected_net_bps,None);
  passive_inventory_target(&mut sell,d("0.25"),d("100"),d("99.8"),d("99.9"),d("0.01"),Decimal::ZERO,d("2"));
  assert_eq!(sell.price,d("100.02"));
  assert!(!safe_resting_inventory_exit(false,d("100.01"),d("0.25"),d("0.25"),d("100"),Decimal::ZERO,d("2")));
  assert!(safe_resting_inventory_exit(false,sell.price,d("0.25"),d("0.25"),d("100"),Decimal::ZERO,d("2")));
 }
 #[test]
 fn entry_preserves_adverse_flow_for_quote_level_economics_and_reducing_side_remains_available(){
  let mut features=RollingFeatures::new(8);
  assert_eq!(entry_markout_for_side(&features,Decimal::ZERO,true),None);
  assert_eq!(entry_markout_for_side(&features,Decimal::ONE,false),Some(Decimal::ZERO));
  for offset in 0..3{features.on_independent_trade_at(AggressorSide::Sell,Decimal::from(100),1_000_000_000+offset*100_000_000);}
  features.on_mid_at(Decimal::from_str("99.9").unwrap(),6_300_000_000);
  features.on_mid_at(Decimal::from_str("99.8").unwrap(),31_300_000_000);
  assert!(features.entry_bid_markout_bps().is_some_and(|value|value<Decimal::ZERO));
  assert!(entry_markout_for_side(&features,Decimal::ZERO,true).is_some_and(|value|value<Decimal::ZERO));
  assert!(entry_markout_for_side(&features,-Decimal::ONE,true).is_some());
 }
 #[test]
 fn live_ladder_gate_uses_quote_price_and_opportunity_for_negative_markout(){
  let mut model=QuoteOpportunityModel::default();
  for i in 0..8{
   let start=1_000_000_000+i*21_000_000_000;
   model.observe_candidates(start,[Some(QuoteCandidate{price:d("99.8"),quantity:d("1"),visible_queue_ahead:Decimal::ZERO}),Some(QuoteCandidate{price:d("99.9"),quantity:d("1"),visible_queue_ahead:Decimal::ZERO}),None],[None;3]);
   if i<2{model.on_public_trade(start+300_000_000,AggressorSide::Sell,d("99.7"),d("1"));}
  }
  model.observe_candidates(1_000_000_000+8*21_000_000_000,[None;3],[None;3]);
  let strat=policy(d("0.01"),d("0.01"),d("1"),d("25"),d("100"),d("10"),Decimal::ZERO,Decimal::ONE);
  let quote=|price|Some(tikr_arcus::SideQuote{price,quantity:d("1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false});
  let mut layers=[quote(d("99.8")),quote(d("99.9")),None];
  let audit=gate_entry_layers(&mut layers,true,d("100"),Some(d("-10")),&strat,&model,false);
  assert!(layers[0].is_some());assert!(layers[1].is_none());assert_eq!(audit.len(),2);
  let mut unknown=[quote(d("99.8")),None,None];
  gate_entry_layers(&mut unknown,true,d("100"),Some(d("-10")),&strat,&QuoteOpportunityModel::default(),false);
  assert!(unknown[0].is_none());
 }
 #[test]
 fn bounded_touch_discovery_quotes_both_sides_without_false_ev(){
  let quote=|price|tikr_arcus::SideQuote{price,quantity:d("0.25"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:false};
  let mut buy=quote(d("99"));let mut sell=quote(d("101"));
  touch_discovery_quote(&mut buy,true,d("99.9"),d("100.1"),d("0.01"));
  touch_discovery_quote(&mut sell,false,d("99.9"),d("100.1"),d("0.01"));
  assert_eq!(buy.price,d("99.9"));assert_eq!(sell.price,d("100.1"));
  assert_eq!(passive_purpose(&buy),Some(OrderPurpose::BoundedPassiveProbe));
  let strat=policy(d("0.01"),d("0.01"),d("1"),d("25"),d("100"),d("10"),Decimal::ZERO,Decimal::ONE);
  let mut bids=[Some(buy),None,None];let mut asks=[Some(sell),None,None];
  let empty=QuoteOpportunityModel::default();
  let ba=gate_entry_layers(&mut bids,true,d("100"),None,&strat,&empty,true);
  let aa=gate_entry_layers(&mut asks,false,d("100"),None,&strat,&empty,true);
  assert!(bids[0].is_some()&&asks[0].is_some());
  assert_eq!(ba[0]["status"],"BOUNDED_TOUCH_DISCOVERY_EV_UNKNOWN");assert_eq!(aa[0]["expected_net_bps"],"UNKNOWN");
 }
 #[test]
 fn selected_sell_entries_keep_buy_inventory_reduction(){
  let quote=|reducing|Some(tikr_arcus::SideQuote{price:d("100"),quantity:d("0.1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:reducing});
  let mut bids=[quote(false),quote(true),None];let mut asks=[quote(false),None,None];
  select_entry_sides(&mut bids,&mut asks,"SELL");
  assert!(bids[0].is_none()&&bids[1].as_ref().is_some_and(|q|q.inventory_reduction_candidate));
  assert!(asks[0].is_some());
 }
 #[test]
 fn profitable_resting_inventory_exit_keeps_queue_when_target_moves_away_or_disappears(){
  let safe=safe_resting_inventory_exit(false,d("100.02"),d("0.2"),d("0.2"),d("100"),Decimal::ZERO,d("1"));
  assert!(safe);
  assert!(keep_resting_exit(false,d("100.02"),None,safe));
  let farther=tikr_arcus::SideQuote{price:d("100.05"),quantity:d("0.2"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:true};
  assert!(keep_resting_exit(false,d("100.02"),Some(&farther),safe));
  let closer=tikr_arcus::SideQuote{price:d("100.01"),..farther};
  assert!(!keep_resting_exit(false,d("100.02"),Some(&closer),safe));
  assert!(!safe_resting_inventory_exit(false,d("100.02"),d("0.2"),d("0.21"),d("100"),Decimal::ZERO,d("1")));
  assert!(!safe_resting_inventory_exit(false,d("100.00"),d("0.2"),d("0.2"),d("100"),Decimal::ZERO,d("1")));
  assert!(safe_resting_inventory_exit(true,d("99.98"),d("-0.2"),d("0.2"),d("100"),Decimal::ZERO,d("1")));
 }
 #[test]
 fn acknowledged_inventory_exit_does_not_consume_its_own_reduction_capacity(){
  let mut ledger=OrderLedger::default();ledger.confirm_position(d("0.2"),d("100"));
  ledger.register_intent("arcus-mm-ask-1".into(),-d("0.1"));
  ledger.acknowledge("arcus-mm-ask-1",Some("venue-1".into())).unwrap();
  let working=[Some(WorkingQuote{client_id:"arcus-mm-ask-1".into(),price:d("100.02"),quantity:d("0.1")}),None,None];
  assert_eq!(ledger.possible_asks(),d("0.1"));
  assert_eq!(owned_working_quantity(&working,&ledger),d("0.1"));
  assert_eq!(ledger.possible_asks()-owned_working_quantity(&working,&ledger),Decimal::ZERO);
  ledger.order_event("arcus-mm-ask-1","CANCELED",None).unwrap();
  assert_eq!(owned_working_quantity(&working,&ledger),Decimal::ZERO);
 }
 #[test]
 fn acknowledged_sell_exit_stays_a_quote_target_during_reconciliation(){
  let mut ledger=OrderLedger::default();ledger.confirm_position(d("0.105051"),d("118.939"));
  ledger.register_intent("arcus-mm-ask-1".into(),-d("0.063017"));
  ledger.acknowledge("arcus-mm-ask-1",Some("venue-1".into())).unwrap();
  let working=[Some(WorkingQuote{client_id:"arcus-mm-ask-1".into(),price:d("118.951"),quantity:d("0.063017")}),None,None];
  let mut strat=policy(d("0.001"),d("0.000001"),d("5"),d("25"),d("125"),d("5"),Decimal::ZERO,Decimal::ONE);
  strat.allow_unmeasured_probe=true;
  let input=AdaptiveInput{bids:vec![DepthLevel{price:d("118.938"),size:d("10")}],asks:vec![DepthLevel{price:d("118.939"),size:d("10")}],prior_mid:Some(d("118.9385")),calibrated_reference:None,confirmed_position:ledger.net_position(),possible_bid_quantity:ledger.possible_bids(),possible_ask_quantity:ledger.possible_asks()-owned_working_quantity(&working,&ledger),daily_cash_pnl:Decimal::ZERO,volatility_bps:Some(d("1")),bid_markout_bps:None,ask_markout_bps:Some(Decimal::ZERO)};
  let mut decision=strat.quote(&input);
  let quote=decision.ask.as_mut().expect("inventory-reducing ask remains available");
  assert!(quote.inventory_reduction_candidate);
  passive_inventory_target(quote,d("0.105051"),d("118.939"),d("118.938"),d("118.939"),d("0.001"),Decimal::ZERO,d("1"));
  let layers=quote_ladder(Some(quote),false,d("0.001"),d("0.000001"),d("0.000001"),d("5"));
  assert!(layers[0].is_some());
  assert!(!stale_quote_requires_cancel(false,working[0].as_ref().unwrap().price,layers[0].as_ref(),d("0.001")));
 }
 #[test]
 fn bounded_acceptance_stops_new_entries_but_keeps_inventory_exits(){
  let quote=|reducing|Some(tikr_arcus::SideQuote{price:d("100"),quantity:d("0.1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:reducing});
  let mut bids=[quote(false),None,None];let mut asks=[quote(true),None,None];
  suppress_new_entries_at_acceptance_end(&mut bids,&mut asks,false);
  assert!(bids[0].is_some()&&asks[0].is_some());
  suppress_new_entries_at_acceptance_end(&mut bids,&mut asks,true);
  assert!(bids[0].is_none()&&asks[0].is_some());
  assert!(!acceptance_entry_cutoff(Some(900),Duration::from_secs(331),300_000));
  assert!(acceptance_entry_cutoff(Some(900),Duration::from_secs(330),300_000));
  assert!(!acceptance_entry_cutoff(None,Duration::ZERO,300_000));
 }
 #[test]
 fn timeout_exit_latch_blocks_reentry_but_keeps_inventory_reduction(){
  let quote=|reducing|Some(tikr_arcus::SideQuote{price:d("100"),quantity:d("0.1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:reducing});
  let mut bids=[quote(false),quote(true),None];let mut asks=[quote(false),None,None];
  suppress_new_entries_after_timeout_exit(&mut bids,&mut asks,false);
  assert!(bids[0].is_some()&&asks[0].is_some());
  suppress_new_entries_after_timeout_exit(&mut bids,&mut asks,true);
  assert!(bids[0].is_none()&&bids[1].is_some()&&asks[0].is_none());
 }
 #[test]
 fn inventory_horizon_keeps_reducing_side_and_removes_late_risk(){
  let quote=|reducing|Some(tikr_arcus::SideQuote{price:d("100"),quantity:d("0.1"),expected_net_bps:None,size_scale:Decimal::ONE,inventory_preference_bps:Decimal::ZERO,inventory_reduction_candidate:reducing});
  let mut bids=[quote(true),None,None];let mut asks=[quote(false),None,None];
  assert!(!suppress_entries_without_exit_time(&mut bids,&mut asks,d("-0.1"),239_999,300_000,60_000));
  assert!(asks[0].is_some());
  assert!(suppress_entries_without_exit_time(&mut bids,&mut asks,d("-0.1"),240_000,300_000,60_000));
  assert!(bids[0].is_some()&&asks[0].is_none());
  let working_asks=[Some(WorkingQuote{client_id:"late-sell".into(),price:d("100"),quantity:d("0.1")}),None,None];
  let empty_working=std::array::from_fn(|_|None);
  assert_eq!(quote_write_schedule(9,Some(d("-0.1")),&empty_working,&working_asks,&bids,&asks,true)[0],3);
  let mut bids=[quote(false),None,None];let mut asks=[quote(true),None,None];
  assert!(suppress_entries_without_exit_time(&mut bids,&mut asks,d("0.1"),240_000,300_000,60_000));
  assert!(bids[0].is_none()&&asks[0].is_some());
  let working_bids=[Some(WorkingQuote{client_id:"late-buy".into(),price:d("100"),quantity:d("0.1")}),None,None];
  assert_eq!(quote_write_schedule(9,Some(d("0.1")),&working_bids,&empty_working,&bids,&asks,true)[0],0);
  let mut bids=[quote(false),None,None];let mut asks=[quote(false),None,None];
  assert!(!suppress_entries_without_exit_time(&mut bids,&mut asks,Decimal::ZERO,300_000,300_000,60_000));
  assert!(bids[0].is_some()&&asks[0].is_some());
 }
 #[test]
 fn hard_exit_waits_for_owned_resting_quotes_to_be_terminal(){
  let mut ledger=OrderLedger::default();ledger.confirm_position(Decimal::ONE,Decimal::from(100));
  ledger.confirm_open_remainder("arcus-mm-ask-1".into(),"venue-1".into(),Decimal::new(-2,1),None);
  ledger.confirm_open_remainder("unrelated".into(),"venue-2".into(),Decimal::new(-1,1),None);
  assert_eq!(owned_quote_blockers_before_ioc(&ledger).len(),1);
  ledger.order_event("arcus-mm-ask-1","CANCELED",None).unwrap();
  assert!(owned_quote_blockers_before_ioc(&ledger).is_empty());
 }
}
