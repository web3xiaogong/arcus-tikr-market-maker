use std::{collections::VecDeque,str::FromStr,time::{SystemTime,UNIX_EPOCH}};
use async_trait::async_trait;
use futures::{stream::BoxStream,SinkExt,StreamExt};
use crate::{BookState,BookUpdate};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use tikr_core::{Level,MarketEvent,MarketKind,Position,Price,Side,Size,Snapshot,Symbol,Timestamp};
use tikr_venue::{OpenOrder,QuoteId,QuoteIntent,Venue,VenueError};
use tokio_tungstenite::{connect_async,tungstenite::Message};

const MAINNET_REST:&str="https://api.arcus.xyz";
const MAINNET_WS:&str="wss://api.arcus.xyz/v1/ws";

/// Accepted tick ladder entry.
#[derive(Debug,Clone,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct TickTier { /// Upper bound, absent on the final tier.
 pub up_to_price:Option<String>, /// Tick for this price tier.
 pub tick:String }
/// Public Arcus market metadata needed to validate order units.
#[derive(Debug,Clone,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct MarketMetadata {
 /// Public display name, e.g. BTC-USD.
 pub market_display_name:String,
 /// Numeric market ID.
 pub market_id:u64,
 /// Current market state.
 pub status:String,
 /// Base symbol.
 pub base_asset:String,
 /// Quote symbol.
 pub quote_asset:String,
 /// Top-level signing tick denominator.
 pub tick_size:String,
 /// Base quantity quantum.
 pub step_size:String,
 /// Minimum quote notional.
 pub min_order_notional:String,
 /// Minimum base size.
 pub min_order_size:String,
 /// Tick constraints by price band.
 #[serde(default)]
 pub tick_tiers:Vec<TickTier>,
}
#[derive(Deserialize)]
struct MarketsEnvelope { markets:Vec<MarketMetadata> }
#[derive(Deserialize)]
struct LevelResponse { bids:Vec<[String;2]>,asks:Vec<[String;2]>,timestamp:Option<u64> }

/// Public read-only Arcus adapter for tikr.
#[derive(Clone)]
pub struct ArcusVenue {
 client:reqwest::Client,
 rest_base:String,
 ws_url:String,
}
impl Default for ArcusVenue { fn default()->Self{Self::mainnet()} }
impl ArcusVenue {
 /// Construct a mainnet public-data adapter. Order methods remain disabled.
 pub fn mainnet()->Self{Self::with_urls(MAINNET_REST,MAINNET_WS)}
 /// Construct an adapter for an explicit API host, typically for offline/test fixtures.
 pub fn with_urls(rest_base:&str,ws_url:&str)->Self{Self{client:reqwest::Client::new(),rest_base:rest_base.trim_end_matches('/').into(),ws_url:ws_url.into()}}
 /// Fetch and validate current market metadata.
 pub async fn market(&self,symbol:&str)->Result<MarketMetadata,VenueError>{
  let r=self.client.get(format!("{}/v1/markets",self.rest_base)).send().await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?;
  let data:MarketsEnvelope=r.error_for_status().map_err(|e|VenueError::Rejected{reason:e.to_string()})?.json().await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?;
  data.markets.into_iter().find(|m|m.market_display_name.eq_ignore_ascii_case(symbol)).ok_or_else(||VenueError::Rejected{reason:format!("market not found: {symbol}")})
 }
 /// Fetch public fee tier table. Account-level fee reads require authenticated account context and are separate.
 pub async fn public_fee_table(&self)->Result<Value,VenueError>{
  self.client.get(format!("{}/v1/feetiers",self.rest_base)).send().await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?.error_for_status().map_err(|e|VenueError::Rejected{reason:e.to_string()})?.json().await.map_err(|e|VenueError::Rejected{reason:e.to_string()})
 }
 async fn rest_snapshot(&self,symbol:&Symbol)->Result<Snapshot,VenueError>{
  validate_symbol(symbol)?;
  let response:LevelResponse=self.client.get(format!("{}/v1/l2OrderBook/{}?nLevels=100",self.rest_base,display_name(symbol))).send().await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?.error_for_status().map_err(|e|VenueError::Rejected{reason:e.to_string()})?.json().await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?;
  let bids=parse_levels(response.bids)?;let asks=parse_levels(response.asks)?;
  let ts=response.timestamp.and_then(|v|v.checked_mul(1000)).unwrap_or_else(now_ns);
  Ok(Snapshot{symbol:symbol.clone(),bids,asks,ts:Timestamp(ts)})
 }
}

fn validate_symbol(s:&Symbol)->Result<(),VenueError>{
 if s.venue.0.as_ref()!="arcus"||s.kind!=MarketKind::Perp{return Err(VenueError::Rejected{reason:"expected arcus perpetual Symbol".into()})}
 Ok(())
}
fn display_name(s:&Symbol)->String{format!("{}-{}",s.base.0,s.quote.0)}
fn now_ns()->u64{SystemTime::now().duration_since(UNIX_EPOCH).ok().and_then(|d|u64::try_from(d.as_nanos()).ok()).unwrap_or(0)}
fn parse_levels(rows:Vec<[String;2]>)->Result<Vec<Level>,VenueError>{
 rows.into_iter().map(|[p,q]|Ok(Level{price:Price(Decimal::from_str(&p).map_err(|e|VenueError::Rejected{reason:e.to_string()})?),size:Size(Decimal::from_str(&q).map_err(|e|VenueError::Rejected{reason:e.to_string()})?)})).collect()
}
fn snapshot_from_book(symbol:&Symbol,book:&BookState,ts:u64)->Snapshot{
 let levels=|bids:bool|book.levels(bids).into_iter().map(|(p,q)|Level{price:Price(p),size:Size(q)}).collect();
 Snapshot{symbol:symbol.clone(),bids:levels(true),asks:levels(false),ts:Timestamp(ts)}
}
fn disabled()->VenueError{VenueError::Rejected{reason:"Arcus order transmission is disabled in this build; signed requests are offline-only".into()}}

#[async_trait]
impl Venue for ArcusVenue {
 fn id(&self)->&str{"arcus"}
 async fn snapshot(&self,symbol:&Symbol)->Result<Snapshot,VenueError>{self.rest_snapshot(symbol).await}
 async fn subscribe(&self,symbol:&Symbol)->Result<BoxStream<'_,MarketEvent>,VenueError>{
  validate_symbol(symbol)?;
  let (mut socket,_)=connect_async(&self.ws_url).await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?;
  socket.send(Message::Text(serde_json::json!({"type":"subscribe","channel":"l2OrderbookUpdates","id":display_name(symbol),"nLevels":100}).to_string().into())).await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?;
  socket.send(Message::Text(serde_json::json!({"type":"subscribe","channel":"trades","id":display_name(symbol)}).to_string().into())).await.map_err(|e|VenueError::Rejected{reason:e.to_string()})?;
  let sym=symbol.clone();let book=BookState::default();
  let stream=futures::stream::unfold((socket,book,VecDeque::<MarketEvent>::new()),move|(mut socket,mut book,mut queued)|{
   let sym=sym.clone();
   async move {
    loop {
     if let Some(event)=queued.pop_front(){return Some((event,(socket,book,queued)));}
     let msg=match socket.next().await { Some(Ok(message))=>message, _=>return None };
     let Message::Text(text)=msg else {continue};
     let value:Value=serde_json::from_str(&text).ok()?;
     let channel=value.get("channel").and_then(Value::as_str).unwrap_or("");
     if channel=="trades" {
      if let Some(rows)=value.get("contents").and_then(Value::as_array){
       for trade in rows {
        let (Some(side),Some(price),Some(size),Some(ts))=(trade.get("side").and_then(Value::as_str),trade.get("price").and_then(Value::as_str),trade.get("size").and_then(Value::as_str),trade.get("timestamp").and_then(Value::as_u64)) else {continue};
        let side=match side {"BUY"=>Side::Bid,"SELL"=>Side::Ask,_=>continue};
        let (Ok(price),Ok(size))=(Decimal::from_str(price),Decimal::from_str(size)) else {continue};
        let Some(ts)=ts.checked_mul(1000) else {continue};
        queued.push_back(MarketEvent::Trade{symbol:sym.clone(),price:Price(price),size:Size(size),side,ts:Timestamp(ts)});
       }
      }
      continue;
     }
     if channel!="l2OrderbookUpdates"{continue}
     let ts=value.get("contents").and_then(|c|c.get("timestamp")).and_then(Value::as_u64).and_then(|v|v.checked_mul(1000)).unwrap_or_else(now_ns);
     match book.apply(&value).ok()? {
      BookUpdate::Snapshot{..}|BookUpdate::Delta{..}=>{
       let snap=snapshot_from_book(&sym,&book,ts);
       return Some((MarketEvent::BookUpdate{snapshot:snap},(socket,book,queued)));
      },
      BookUpdate::Duplicate{..}=>continue
     }
    }
   }
  });
  Ok(Box::pin(stream))
 }
 async fn quote(&self,_intent:QuoteIntent)->Result<QuoteId,VenueError>{Err(disabled())}
 async fn requote(&self,_id:QuoteId,_intent:QuoteIntent)->Result<(),VenueError>{Err(disabled())}
 async fn cancel(&self,_id:QuoteId)->Result<(),VenueError>{Err(disabled())}
 async fn cancel_all(&self,_symbol:&Symbol)->Result<(),VenueError>{Err(disabled())}
 async fn position(&self,_symbol:&Symbol)->Result<Position,VenueError>{Err(VenueError::Rejected{reason:"account position requires an authenticated authoritative account snapshot".into()})}
 async fn fills_since(&self,_symbol:&Symbol,_since_ts:u64)->Result<Vec<tikr_core::Fill>,VenueError>{Err(VenueError::Rejected{reason:"account fill reconciliation is unavailable in read-only mode".into()})}
 async fn open_orders(&self,_symbol:&Symbol)->Result<Vec<OpenOrder>,VenueError>{Err(VenueError::Rejected{reason:"open-order reconciliation is unavailable in read-only mode".into()})}
 async fn market_close(&self,_symbol:&Symbol,_side:Side,_qty:Size)->Result<(),VenueError>{Err(disabled())}
 async fn reduce_only_limit(&self,_symbol:&Symbol,_side:Side,_price:Price,_size:Size)->Result<QuoteId,VenueError>{Err(disabled())}
}


