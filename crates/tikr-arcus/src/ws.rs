use std::sync::{atomic::{AtomicU64, Ordering}, Arc};
use std::time::Duration;

use async_trait::async_trait;
use futures::{sink::SinkExt, stream::{BoxStream, StreamExt}};
use serde_json::{json, Value};
use tokio::{sync::{broadcast, mpsc, OwnedSemaphorePermit, Semaphore}, time::timeout};
use tokio_tungstenite::{connect_async, tungstenite::Message};

use crate::SignedEnvelope;

#[async_trait]
pub trait ArcusWsTransport: Send + Sync {
    async fn post(&self, method: &str, payload: Value, signed: &SignedEnvelope) -> Result<Value, String>;
    async fn subscribe(&self, channel: &str, id: &str, extra: Value) -> Result<(), String>;
    fn events(&self) -> BoxStream<'static, Value>;
}

/// One persistent WS connection multiplexing account/market events and RPC replies.
#[derive(Clone)]
pub struct ArcusWsClient {
    outgoing: mpsc::Sender<Value>,
    incoming: broadcast::Sender<Value>,
    next_id: Arc<AtomicU64>,
    normal_slots: Arc<Semaphore>,
    cancel_slots: Arc<Semaphore>,
}

impl ArcusWsClient {
    pub async fn connect(url: &str) -> Result<Self, String> {
        let (socket, _) = connect_async(url).await.map_err(|e| e.to_string())?;
        let (mut sink, mut stream) = socket.split();
        let (out_tx, mut out_rx) = mpsc::channel::<Value>(256);
        let (in_tx, _) = broadcast::channel::<Value>(2048);
        let event_tx = in_tx.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    outbound = out_rx.recv() => {
                        let Some(value) = outbound else { break };
                        if sink.send(Message::Text(value.to_string().into())).await.is_err() {
                            let _ = event_tx.send(json!({"_transport":"write_failed"}));
                            break;
                        }
                    }
                    incoming = stream.next() => {
                        match incoming {
                            Some(Ok(Message::Text(text))) => if let Ok(value)=serde_json::from_str::<Value>(text.as_str()) { let _=event_tx.send(value); },
                            Some(Ok(Message::Ping(bytes))) => { let _=sink.send(Message::Pong(bytes)).await; },
                            Some(Ok(Message::Close(_))) | None | Some(Err(_)) => { let _=event_tx.send(json!({"_transport":"disconnected"})); break; },
                            _ => {}
                        }
                    }
                }
            }
        });
        Ok(Self { outgoing: out_tx, incoming: in_tx, next_id: Arc::new(AtomicU64::new(1)), normal_slots:Arc::new(Semaphore::new(48)), cancel_slots:Arc::new(Semaphore::new(2)) })
    }
}

#[async_trait]
impl ArcusWsTransport for ArcusWsClient {
    async fn post(&self, method: &str, payload: Value, signed: &SignedEnvelope) -> Result<Value, String> {
        let permit:OwnedSemaphorePermit=if matches!(method,"cancelOrder"|"cancelAllOrders"|"scheduleCancel") {self.cancel_slots.clone().acquire_owned().await.map_err(|_|"cancel RPC semaphore closed".to_owned())?}else{self.normal_slots.clone().acquire_owned().await.map_err(|_|"RPC semaphore closed".to_owned())?};
        let id=self.next_id.fetch_add(1,Ordering::Relaxed);
        let mut receiver=self.incoming.subscribe();
        self.outgoing.send(json!({"type":"post","id":id,"request":{"type":method,"payload":payload,"apiKey":signed.api_key,"timestamp":signed.timestamp_ns,"signature":signed.signature}})).await.map_err(|_|"websocket writer stopped".to_owned())?;
        timeout(Duration::from_secs(10),async move {
            loop {
                match receiver.recv().await {
                    Ok(value) if value.get("id").and_then(Value::as_u64)==Some(id)=>return Ok(value),
                    Ok(value) if value.get("_transport").is_some()=>return Err("websocket disconnected during RPC; submission state is ambiguous".to_owned()),
                    Ok(_)=>continue,
                    Err(broadcast::error::RecvError::Lagged(n))=>return Err(format!("websocket reader lagged by {n} frames; RPC outcome requires reconciliation")),
                    Err(broadcast::error::RecvError::Closed)=>return Err("websocket event reader stopped".to_owned()),
                }
            }
        }).await.map_err(|_|"websocket RPC response timed out; submission state is ambiguous".to_owned())?
            .map(|response|{drop(permit);response})
    }
    async fn subscribe(&self,channel:&str,id:&str,extra:Value)->Result<(),String>{
        let mut frame=json!({"type":"subscribe","channel":channel,"id":id});
        if let (Some(dst),Some(src))=(frame.as_object_mut(),extra.as_object()){for(k,v)in src{dst.insert(k.clone(),v.clone());}}
        self.outgoing.send(frame).await.map_err(|_|"websocket writer stopped".to_owned())
    }
    fn events(&self)->BoxStream<'static,Value>{
        let receiver=self.incoming.subscribe();
        Box::pin(futures::stream::unfold(receiver,|mut rx|async move{loop{match rx.recv().await{Ok(v)=>return Some((v,rx)),Err(broadcast::error::RecvError::Lagged(n))=>return Some((json!({"_transport":"receiver_lagged","skipped_frames":n}),rx)),Err(broadcast::error::RecvError::Closed)=>return None}}}))
    }
}

#[cfg(test)]
mod tests{
 use super::*;

 #[tokio::test]
 async fn event_reader_turns_broadcast_lag_into_pause_signal(){
  let(outgoing,_)=mpsc::channel(1);let(incoming,_)=broadcast::channel(2048);
  let client=ArcusWsClient{outgoing,incoming:incoming.clone(),next_id:Arc::new(AtomicU64::new(1)),normal_slots:Arc::new(Semaphore::new(48)),cancel_slots:Arc::new(Semaphore::new(2))};
  let mut events=client.events();
  for n in 0..2050{let _=incoming.send(json!({"n":n}));}
  let signal=events.next().await.unwrap();
  assert_eq!(signal["_transport"],"receiver_lagged");assert!(signal["skipped_frames"].as_u64().unwrap()>=2);
 }

 #[tokio::test]
 async fn quote_rpc_capacity_cannot_consume_reserved_cancel_slots(){
  let(outgoing,_)=mpsc::channel(1);let(incoming,_)=broadcast::channel(8);
  let client=ArcusWsClient{outgoing,incoming,next_id:Arc::new(AtomicU64::new(1)),normal_slots:Arc::new(Semaphore::new(48)),cancel_slots:Arc::new(Semaphore::new(2))};
  let all_normal=client.normal_slots.clone().try_acquire_many_owned(48).unwrap();
  assert_eq!(client.normal_slots.available_permits(),0);assert_eq!(client.cancel_slots.available_permits(),2);
  drop(all_normal);
 }
}
