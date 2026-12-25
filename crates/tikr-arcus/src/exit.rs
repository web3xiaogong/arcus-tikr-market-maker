use rust_decimal::Decimal;
use tikr_core::Side;

/// Why the actual account position should be reduced.
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum ExitReason { TakeProfit, StopLoss, TrailingStop, Timeout }
/// A position-reducing order instruction sized from current confirmed net position.
#[derive(Debug,Clone,Copy,PartialEq)]
pub struct ExitInstruction {
 /// SELL closes long; BUY closes short.
 pub side:Side,
 /// Current absolute net position, refreshed after every partial fill.
 pub quantity:Decimal,
 /// Always true for this policy.
 pub reduce_only:bool,
 /// Trigger reason.
 pub reason:ExitReason,
}
/// Position exit thresholds; rates are bps and time is milliseconds.
#[derive(Debug,Clone)]
pub struct PositionExitPolicy {
 /// Take-profit threshold in bps.
 pub take_profit_bps:Decimal,
 /// Stop-loss threshold in bps.
 pub stop_loss_bps:Decimal,
 /// Trailing drawdown from best favorable price in bps.
 pub trailing_drawdown_bps:Decimal,
 /// Maximum inventory age.
 pub timeout_ms:u64,
}
/// Stateful high/low watermark for the trailing exit.
#[derive(Debug,Default,Clone)]
pub struct PositionExitState { favorable_extreme:Option<Decimal>, direction:Option<bool>, entry_price:Option<Decimal> }
impl PositionExitState {
 /// Evaluate against confirmed net position and actual mark/reference price.
 pub fn evaluate(&mut self,policy:&PositionExitPolicy,net_position:Decimal,entry_price:Decimal,current_price:Decimal,held_ms:u64)->Option<ExitInstruction>{
  if net_position.is_zero()||entry_price<=Decimal::ZERO||current_price<=Decimal::ZERO{self.favorable_extreme=None;self.direction=None;self.entry_price=None;return None}
  let long=net_position>Decimal::ZERO;
  if self.direction!=Some(long)||self.entry_price!=Some(entry_price){self.favorable_extreme=None;self.direction=Some(long);self.entry_price=Some(entry_price);}
  let move_bps=if long{(current_price-entry_price)*Decimal::from(10_000)/entry_price}else{(entry_price-current_price)*Decimal::from(10_000)/entry_price};
  let favorable=if long{current_price>=entry_price}else{current_price<=entry_price};
  if favorable {
   let old=self.favorable_extreme.unwrap_or(entry_price);
   self.favorable_extreme=Some(if long{old.max(current_price)}else{old.min(current_price)});
  }
  let reason=if move_bps<=-policy.stop_loss_bps {Some(ExitReason::StopLoss)}
  else if move_bps>=policy.take_profit_bps {Some(ExitReason::TakeProfit)}
  else if self.favorable_extreme.is_some_and(|peak|{
    if long{(peak-current_price)*Decimal::from(10_000)/peak>=policy.trailing_drawdown_bps}
    else{(current_price-peak)*Decimal::from(10_000)/peak>=policy.trailing_drawdown_bps}
  }){Some(ExitReason::TrailingStop)}
  else if held_ms>=policy.timeout_ms {Some(ExitReason::Timeout)}
  else{None};
  reason.map(|reason|ExitInstruction{side:if long{Side::Ask}else{Side::Bid},quantity:net_position.abs(),reduce_only:true,reason})
 }
}

#[cfg(test)]
mod tests {
 use super::*;
 fn d(s:&str)->Decimal{s.parse().unwrap()}
 fn policy()->PositionExitPolicy{PositionExitPolicy{take_profit_bps:d("500"),stop_loss_bps:d("100"),trailing_drawdown_bps:d("50"),timeout_ms:60_000}}
 #[test]fn reduce_only_side_and_qty_follow_actual_net_after_partial_fill(){
  let mut s=PositionExitState::default();let mut take_profit=policy();take_profit.take_profit_bps=d("100");
  let i=s.evaluate(&take_profit,d("0.25"),d("100"),d("102"),1_000).unwrap();
  assert_eq!(i.side,Side::Ask);assert_eq!(i.quantity,d("0.25"));assert!(i.reduce_only);assert_eq!(i.reason,ExitReason::TakeProfit);
  let mut s=PositionExitState::default();let j=s.evaluate(&take_profit,d("-0.4"),d("100"),d("98"),1_000).unwrap();assert_eq!(j.side,Side::Bid);assert_eq!(j.quantity,d("0.4"));
 }
 #[test]fn trailing_and_timeout_are_position_scoped(){
  let mut s=PositionExitState::default();assert!(s.evaluate(&policy(),d("1"),d("100"),d("101"),1_000).is_none());
  let i=s.evaluate(&policy(),d("1"),d("100"),d("100.4"),2_000).unwrap();assert_eq!(i.reason,ExitReason::TrailingStop);
  let mut s=PositionExitState::default();let t=s.evaluate(&policy(),d("-1"),d("100"),d("100"),60_000).unwrap();assert_eq!(t.reason,ExitReason::Timeout);assert_eq!(t.side,Side::Bid);
 }
 #[test]fn stop_loss_has_correct_reduce_only_side_quantity(){let mut s=PositionExitState::default();let mut p=policy();p.stop_loss_bps=d("50");let i=s.evaluate(&p,d("0.3"),d("100"),d("99"),1_000).unwrap();assert_eq!(i.reason,ExitReason::StopLoss);assert_eq!(i.side,Side::Ask);assert_eq!(i.quantity,d("0.3"));assert!(i.reduce_only);let j=s.evaluate(&p,d("-0.4"),d("100"),d("101"),1_000).unwrap();assert_eq!(j.reason,ExitReason::StopLoss);assert_eq!(j.side,Side::Bid);assert_eq!(j.quantity,d("0.4"));assert!(j.reduce_only);}
 #[test]fn flat_reopen_or_direction_reversal_resets_trailing_extreme(){let mut s=PositionExitState::default();let mut p=policy();p.take_profit_bps=d("5000");p.stop_loss_bps=d("5000");assert!(s.evaluate(&p,d("1"),d("100"),d("120"),1_000).is_none());assert!(s.evaluate(&p,Decimal::ZERO,d("100"),d("100"),2_000).is_none());assert!(s.evaluate(&p,d("1"),d("100"),d("100"),3_000).is_none());let mut reverse=PositionExitState::default();assert!(reverse.evaluate(&p,d("-1"),d("100"),d("80"),1_000).is_none());assert!(reverse.evaluate(&p,d("1"),d("100"),d("100"),2_000).is_none());}
}
