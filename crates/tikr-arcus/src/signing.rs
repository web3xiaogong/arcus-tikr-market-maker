use ed25519_dalek::{Signer as _, SigningKey};
use rust_decimal::Decimal;
use serde::Serialize;
use std::str::FromStr;
use thiserror::Error;

/// Protocol conversion/signing failures.
#[derive(Debug, Error, PartialEq, Eq)]
pub enum SignError {
    /// Decimal amount is not an exact multiple of the market unit.
    #[error("amount is not an exact multiple of market unit")]
    InexactUnits,
    /// Amount or unit is zero/negative.
    #[error("amount and unit must be positive")]
    NonPositive,
    /// Integer representation exceeds supported range.
    #[error("integer amount overflow")]
    Overflow,
    /// Invalid key or address/client/order fields.
    #[error("invalid signing input: {0}")]
    Invalid(String),
}

/// Convert a human decimal amount into exact integer ticks or quantums.
pub fn decimal_units(amount: Decimal, unit: Decimal) -> Result<u64, SignError> {
    if amount <= Decimal::ZERO || unit <= Decimal::ZERO { return Err(SignError::NonPositive); }
    let q = amount / unit;
    if q.fract() != Decimal::ZERO { return Err(SignError::InexactUnits); }
    q.to_string().parse::<u64>().map_err(|_| SignError::Overflow)
}

/// Ed25519 API-key signer for offline payload construction.
pub struct ArcusSigner(SigningKey);

impl ArcusSigner {
    /// Load a 32-byte Ed25519 seed from 64 hexadecimal characters.
    pub fn from_seed_hex(seed_hex: &str) -> Result<Self, SignError> {
        let bytes = hex::decode(seed_hex).map_err(|_| SignError::Invalid("seed must be hex".into()))?;
        let seed: [u8;32] = bytes.try_into().map_err(|_| SignError::Invalid("seed must be 32 bytes".into()))?;
        Ok(Self(SigningKey::from_bytes(&seed)))
    }
    /// Lowercase 64-character Ed25519 public key used as Arcus API key.
    pub fn api_key(&self) -> String { hex::encode(self.0.verifying_key().to_bytes()) }
    /// Sign canonical bytes and return lowercase hex signature.
    pub fn sign(&self, bytes: &[u8]) -> String { hex::encode(self.0.sign(bytes).to_bytes()) }
    /// Build and sign a place-order typed payload. This does not submit it.
    pub fn sign_place(&self, payload: &PlacePayload) -> Result<SignedEnvelope, SignError> {
        let bytes = payload.canonical_bytes()?;
        let signature = self.sign(&bytes);
        Ok(SignedEnvelope { api_key:self.api_key(), timestamp_ns:payload.timestamp_ns.to_string(), signature, canonical_payload:String::from_utf8(bytes).expect("JSON is UTF-8") })
    }
    /// Build and sign a cancel-order typed payload. This does not submit it.
    pub fn sign_cancel(&self, payload: &CancelPayload) -> Result<SignedEnvelope, SignError> {
        let bytes = payload.canonical_bytes()?;
        let signature = self.sign(&bytes);
        Ok(SignedEnvelope { api_key:self.api_key(), timestamp_ns:payload.timestamp_ns.to_string(), signature, canonical_payload:String::from_utf8(bytes).expect("JSON is UTF-8") })
    }
    /// Build and sign a typed modify payload. This does not submit it.
    pub fn sign_modify(&self, payload: &ModifyPayload) -> Result<SignedEnvelope, SignError> {
        let bytes = payload.canonical_bytes()?;
        let signature = self.sign(&bytes);
        Ok(SignedEnvelope { api_key:self.api_key(), timestamp_ns:payload.timestamp_ns.to_string(), signature, canonical_payload:String::from_utf8(bytes).expect("JSON is UTF-8") })
    }
    /// Legacy Arcus RPC signing form used by scheduleCancel/cancelAll operations.
    /// The payload JSON is compact with canonical key order from serde_json.
    pub fn sign_legacy_action(&self, action:&str, timestamp_ns:u64, payload:&serde_json::Value)->Result<SignedEnvelope,SignError>{
        if action.is_empty()||timestamp_ns==0||!payload.is_object(){return Err(SignError::Invalid("legacy action, timestamp, and object payload required".into()));}
        let payload_bytes=serde_json::to_vec(payload).map_err(|e|SignError::Invalid(e.to_string()))?;
        let mut canonical=timestamp_ns.to_string().into_bytes();canonical.extend_from_slice(action.as_bytes());canonical.extend_from_slice(&payload_bytes);
        let signature=self.sign(&canonical);
        Ok(SignedEnvelope{api_key:self.api_key(),timestamp_ns:timestamp_ns.to_string(),signature,canonical_payload:String::from_utf8(canonical).map_err(|e|SignError::Invalid(e.to_string()))?})
    }
}

/// Signed request metadata. Never includes the private seed.
#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all="camelCase")]
pub struct SignedEnvelope {
    /// Public API key.
    pub api_key:String,
    /// Unix epoch nanoseconds.
    pub timestamp_ns:String,
    /// Ed25519 signature over canonical payload.
    pub signature:String,
    /// Canonical signed bytes in UTF-8 form, for offline review.
    pub canonical_payload:String,
}

/// Typed place-order fields. Amounts are decimal values; signing uses exact tick units.
#[derive(Debug, Clone)]
pub struct PlacePayload {
    /// Lowercase master Ethereum address.
    pub address:String,
    /// Subaccount index.
    pub account_index:u32,
    /// Optional verbatim client ID.
    pub client_id:Option<String>,
    /// Unix epoch nanoseconds; same value is sent in request envelope.
    pub timestamp_ns:u64,
    /// Good-til time in epoch microseconds, converted to nanoseconds for signature.
    pub good_til_time_micros:u64,
    /// Market ID.
    pub market_id:u64,
    /// Price in USD.
    pub price:Decimal,
    /// Base quantity.
    pub quantity:Decimal,
    /// Market top-level tick size (signature denominator).
    pub tick_size:Decimal,
    /// Market quantity step.
    pub step_size:Decimal,
    /// Buy=0, sell=1.
    pub side:u8,
    /// Arcus TIF: GTT=0, FOK=1, IOC=2, ALO=3.
    pub tif:u8,
    /// Reduce-only bit.
    pub reduce_only:bool,
}

#[derive(Serialize)]
struct CanonicalPlace<'a> {
    ad:&'a str, ai:u32,
    #[serde(skip_serializing_if="Option::is_none")] c:Option<&'a str>,
    ct:u64, g:u64, m:u64, op:u8, p:u64, q:u64, r:u8, s:u8, t:u8, v:u8,
}

impl PlacePayload {
    /// Produce fixed-order JSON (alphabetical keys, no whitespace) used by Scheme 1.
    pub fn canonical_bytes(&self) -> Result<Vec<u8>, SignError> {
        validate_common(&self.address,self.client_id.as_deref())?;
        if self.side>1 || self.tif>3 || self.timestamp_ns==0 { return Err(SignError::Invalid("side/tif/timestamp".into())); }
        let g=self.good_til_time_micros.checked_mul(1_000).ok_or(SignError::Overflow)?;
        let p=decimal_units(self.price,self.tick_size)?;
        let q=decimal_units(self.quantity,self.step_size)?;
        let address=self.address.to_lowercase();
        let value=CanonicalPlace{ad:&address,ai:self.account_index,c:self.client_id.as_deref(),ct:self.timestamp_ns,g,m:self.market_id,op:1,p,q,r:u8::from(self.reduce_only),s:self.side,t:self.tif,v:1};
        serde_json::to_vec(&value).map_err(|e|SignError::Invalid(e.to_string()))
    }
    /// Human-readable request payload used in a post envelope; no network action is performed.
    pub fn request_payload(&self) -> Result<serde_json::Value, SignError> {
        self.canonical_bytes()?;
        Ok(serde_json::json!({
            "address":self.address.to_lowercase(),"accountIndex":self.account_index,
            "clientId":self.client_id,"marketId":self.market_id,
            "orderSide":if self.side==0 {"BUY"} else {"SELL"},
            "orderType":"LIMIT","timeInForce":match self.tif {0=>"GTT",1=>"FOK",2=>"IOC",_=>"ALO"},
            "goodTilTime":self.good_til_time_micros.to_string(),
            "quantity":self.quantity.normalize().to_string(),"price":self.price.normalize().to_string(),
            "reduceOnly":self.reduce_only
        }))
    }
}

/// Typed cancel-order fields; provide exactly one of order_id or client_id.
#[derive(Debug, Clone)]
pub struct CancelPayload {
    /// Lowercase master Ethereum address.
    pub address:String,
    /// Subaccount index.
    pub account_index:u32,
    /// Optional client ID, verbatim.
    pub client_id:Option<String>,
    /// Optional server order ID, verbatim.
    pub order_id:Option<String>,
    /// Unix epoch nanoseconds.
    pub timestamp_ns:u64,
    /// Market ID.
    pub market_id:u64,
}
#[derive(Serialize)]
struct CanonicalCancel<'a> {
    ad:&'a str, ai:u32,
    #[serde(skip_serializing_if="Option::is_none")] c:Option<&'a str>,
    ct:u64,
    #[serde(skip_serializing_if="Option::is_none")] id:Option<&'a str>,
    m:u64, op:u8, v:u8,
}
impl CancelPayload {
    /// Produce fixed-order JSON used by Scheme 1.
    pub fn canonical_bytes(&self)->Result<Vec<u8>,SignError>{
        validate_common(&self.address,self.client_id.as_deref())?;
        if self.timestamp_ns==0 || self.order_id.is_some()==self.client_id.is_some(){return Err(SignError::Invalid("exactly one orderId/clientId and timestamp required".into()));}
        let address=self.address.to_lowercase();
        serde_json::to_vec(&CanonicalCancel{ad:&address,ai:self.account_index,c:self.client_id.as_deref(),ct:self.timestamp_ns,id:self.order_id.as_deref(),m:self.market_id,op:2,v:1}).map_err(|e|SignError::Invalid(e.to_string()))
    }
}

/// Typed modify-order fields; the replacement quantity is the new total size.
#[derive(Debug, Clone)]
pub struct ModifyPayload {
    pub address:String,
    pub account_index:u32,
    pub client_id:Option<String>,
    pub order_id:Option<String>,
    pub timestamp_ns:u64,
    pub good_til_time_micros:u64,
    pub market_id:u64,
    pub price:Decimal,
    pub quantity:Decimal,
    pub tick_size:Decimal,
    pub step_size:Decimal,
    pub side:u8,
    pub tif:u8,
    pub reduce_only:bool,
}
#[derive(Serialize)]
struct CanonicalModify<'a> {
    ad:&'a str, ai:u32,
    #[serde(skip_serializing_if="Option::is_none")] c:Option<&'a str>,
    ct:u64, g:u64,
    #[serde(skip_serializing_if="Option::is_none")] id:Option<&'a str>,
    m:u64, op:u8, p:u64, q:u64, r:u8, s:u8, t:u8, v:u8,
}
impl ModifyPayload {
    pub fn canonical_bytes(&self)->Result<Vec<u8>,SignError>{
        validate_common(&self.address,self.client_id.as_deref())?;
        if self.timestamp_ns==0||self.side>1||self.tif>3||self.order_id.is_some()==self.client_id.is_some(){return Err(SignError::Invalid("modify identifiers/side/tif/timestamp".into()));}
        let g=self.good_til_time_micros.checked_mul(1_000).ok_or(SignError::Overflow)?;
        let p=decimal_units(self.price,self.tick_size)?;
        let q=decimal_units(self.quantity,self.step_size)?;
        let address=self.address.to_lowercase();
        serde_json::to_vec(&CanonicalModify{ad:&address,ai:self.account_index,c:self.client_id.as_deref(),ct:self.timestamp_ns,g,id:self.order_id.as_deref(),m:self.market_id,op:3,p,q,r:u8::from(self.reduce_only),s:self.side,t:self.tif,v:1}).map_err(|e|SignError::Invalid(e.to_string()))
    }
    pub fn request_payload(&self)->Result<serde_json::Value,SignError>{
        self.canonical_bytes()?;
        let mut value=serde_json::json!({"address":self.address.to_lowercase(),"accountIndex":self.account_index,"marketId":self.market_id,"timeInForce":match self.tif{0=>"GTT",1=>"FOK",2=>"IOC",_=>"ALO"},"goodTilTime":self.good_til_time_micros.to_string(),"quantity":self.quantity.normalize().to_string(),"price":self.price.normalize().to_string(),"side":if self.side==0{"BUY"}else{"SELL"},"reduceOnly":self.reduce_only});
        if let Some(client_id)=&self.client_id{value["clientId"]=serde_json::json!(client_id);}
        if let Some(order_id)=&self.order_id{value["orderId"]=serde_json::json!(order_id);}
        Ok(value)
    }
}
fn validate_common(address:&str,client_id:Option<&str>)->Result<(),SignError>{
    if address.len()!=42 || !address.starts_with("0x") || !address[2..].bytes().all(|c|c.is_ascii_hexdigit()) {return Err(SignError::Invalid("address must be 0x hex".into()));}
    if client_id.is_some_and(|s|s.is_empty()){return Err(SignError::Invalid("empty client id must be omitted".into()));}
    Ok(())
}

/// Parse a decimal from a string without passing through binary floating point.
pub fn decimal_from_str(value:&str)->Result<Decimal,SignError>{
    Decimal::from_str(value).map_err(|_|SignError::Invalid("invalid decimal string".into()))
}

#[cfg(test)]
mod tests {
 use super::*;
 #[test] fn exact_units_and_rejects_fraction(){assert_eq!(decimal_units(Decimal::new(25,1),Decimal::new(1,1)).unwrap(),25);assert_eq!(decimal_units(Decimal::new(11,2),Decimal::new(1,1)),Err(SignError::InexactUnits));}
 #[test] fn canonical_place_uses_ns_timestamp_lowercase_address_and_original_client_id(){
  let p=PlacePayload{address:"0xABCDEFabcdefABCDEFabcdefABCDEFabcdefABCD".into(),account_index:2,client_id:Some("MiXeD".into()),timestamp_ns:1_700_000_000_000_000_000,good_til_time_micros:4_102_444_800_000_000,market_id:1,price:Decimal::new(123450,1),quantity:Decimal::new(25,2),tick_size:Decimal::new(1,1),step_size:Decimal::new(1,2),side:0,tif:3,reduce_only:false};
  let s=String::from_utf8(p.canonical_bytes().unwrap()).unwrap();
  assert_eq!(s,r#"{"ad":"0xabcdefabcdefabcdefabcdefabcdefabcdefabcd","ai":2,"c":"MiXeD","ct":1700000000000000000,"g":4102444800000000000,"m":1,"op":1,"p":123450,"q":25,"r":0,"s":0,"t":3,"v":1}"#);
 }
 #[test] fn cancel_requires_exactly_one_identifier(){let p=CancelPayload{address:"0xabcdefabcdefabcdefabcdefabcdefabcdefabcd".into(),account_index:0,client_id:Some("CaseSensitive".into()),order_id:None,timestamp_ns:1,market_id:1};assert!(p.canonical_bytes().is_ok());let mut bad=p.clone();bad.order_id=Some("id".into());assert!(bad.canonical_bytes().is_err());}
}
