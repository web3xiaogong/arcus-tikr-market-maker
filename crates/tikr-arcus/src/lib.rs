//! Arcus perpetuals protocol primitives and a guarded tikr adapter.
//!
//! Public market data and offline order signing are supported. Order transmission,
//! account access, reconciliation and position-changing methods fail closed.
mod book;
mod auth;
mod exit;
mod expansion;
mod features;
mod lifecycle;
mod opportunity;
mod signing;
mod strategy;
mod venue;
mod ws;

pub use book::{BookState,BookUpdate,SequenceError};
pub use auth::{AccountFeeSnapshot,AccountFill,AccountOrder,AccountSnapshot,ActualRiskInput,ArcusAuthConfig,ArcusHttp,AuthArcusSession,AuthError,HttpRequest,HttpResponse,OrderRequest,ReqwestArcusHttp,SubmissionReceipt,parse_account_snapshot};
pub use exit::{ExitInstruction,ExitReason,PositionExitPolicy,PositionExitState};
pub use expansion::{ExpansionDecision,ExpansionWindow,evaluate_expansion};
pub use features::{AggressorSide,RollingFeatures};
pub use lifecycle::{Exposure,LedgerError,OrderLedger,OrderPhase,OrderPurpose,PaperFill,RiskLimits,SendBlock,admit_order,admit_order_for,admit_order_replacing,allow_send};
pub use opportunity::{QuoteCandidate,QuoteOpportunityModel,OpportunityEvidence,QuoteEconomics,assess_quote_economics};
pub use signing::{ArcusSigner,CancelPayload,ModifyPayload,PlacePayload,SignedEnvelope,SignError,decimal_from_str,decimal_units};
pub use strategy::{AdaptiveInput,AdaptiveMm,CostModel,DepthLevel,FeeProvenance,QuoteDecision,SideQuote};
pub use venue::{ArcusVenue,MarketMetadata,TickTier};
pub use ws::{ArcusWsClient,ArcusWsTransport};

use serde::{Deserialize,Serialize};

/// Public trade row. Arcus trade timestamps are epoch microseconds.
#[derive(Debug,Clone,Serialize,Deserialize)]
#[serde(rename_all="camelCase")]
pub struct PublicTrade {
 /// Trade identifier; deduplicate this across REST and WebSocket sources.
 pub trade_id:String,
 /// Market display name.
 pub market_display_name:String,
 /// Execution price as an exact decimal string.
 pub price:String,
 /// Executed base size as an exact decimal string.
 pub size:String,
 /// Unix epoch microseconds (not nanoseconds).
 pub timestamp:u64,
 /// Exchange sequence number.
 pub sequence_number:u64,
 /// Optional REST side field; WebSocket rows may omit it.
 pub side:Option<String>,
 /// Taker order ID groups pairings from one market sweep.
 pub taker_order_id:Option<String>,
}

/// Convert an exchange epoch-microsecond timestamp to tikr's epoch-nanosecond unit.
pub fn micros_to_nanos(timestamp_micros:u64)->Option<u64>{timestamp_micros.checked_mul(1_000)}
/// Parse a documented epoch-nanosecond timestamp without guessing its unit.
pub fn parse_nanos(value:&str)->Result<u64,std::num::ParseIntError>{value.parse()}

#[cfg(test)]
mod tests {
 use super::*;
 #[test]fn timestamp_units_are_explicit_and_overflow_checked(){
  assert_eq!(micros_to_nanos(1_712_345_679_000_000),Some(1_712_345_679_000_000_000));
  assert_eq!(micros_to_nanos(u64::MAX),None);
  assert_eq!(parse_nanos("1712345679000000000").unwrap(),1_712_345_679_000_000_000);
 }
}
