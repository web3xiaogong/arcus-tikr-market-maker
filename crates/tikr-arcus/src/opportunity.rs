use std::collections::VecDeque;
use rust_decimal::Decimal;
use crate::features::AggressorSide;

const WINDOW_NS:u64=20_000_000_000;
const MAX_HISTORY:usize=32;
const MIN_WINDOWS:usize=8;

#[derive(Debug,Clone,Copy)]
pub struct QuoteCandidate { pub price:Decimal, pub quantity:Decimal, pub visible_queue_ahead:Decimal }

#[derive(Debug,Clone,Copy)]
struct Window { start_ns:u64, candidate:QuoteCandidate, through:bool, at_price_volume:Decimal }

#[derive(Debug,Clone,Copy,Default)]
struct Outcome { through:bool, queue_cleared:bool }

#[derive(Debug,Clone,Copy,Default)]
pub struct OpportunityEvidence {
 pub completed_windows:usize,
 pub strict_through:usize,
 pub visible_queue_cleared:usize,
 pub opportunity_count:usize,
 /// Conservative public touch frequency; this is not this account's fill probability.
 pub opportunity_rate_proxy:Option<Decimal>,
}

#[derive(Debug,Default)]
pub struct QuoteOpportunityModel {
 active:[[Option<Window>;3];2],
 history:[[VecDeque<Outcome>;3];2],
}

impl QuoteOpportunityModel {
 pub fn reset(&mut self){*self=Self::default()}

 /// Complete prior 20-second windows, then start new non-overlapping windows
 /// for the current three-level quote policy. Even withheld candidates are
 /// observed, so the admission rule can learn without sending orders.
 pub fn observe_candidates(&mut self,now_ns:u64,bids:[Option<QuoteCandidate>;3],asks:[Option<QuoteCandidate>;3]){
  for (side,candidates) in [bids,asks].into_iter().enumerate(){
   for (level,candidate) in candidates.into_iter().enumerate(){
    if let Some(window)=self.active[side][level].filter(|w|now_ns.saturating_sub(w.start_ns)>=WINDOW_NS){
     let outcome=Outcome{through:window.through,queue_cleared:window.at_price_volume>=window.candidate.visible_queue_ahead+window.candidate.quantity};
     let history=&mut self.history[side][level];history.push_back(outcome);
     if history.len()>MAX_HISTORY{history.pop_front();}
     self.active[side][level]=None;
    }
    if self.active[side][level].is_none(){
     self.active[side][level]=candidate.filter(|c|c.price>Decimal::ZERO&&c.quantity>Decimal::ZERO).map(|candidate|Window{start_ns:now_ns,candidate,through:false,at_price_volume:Decimal::ZERO});
    }
   }
  }
 }

 /// A unique, fresh public trade print may consume visible queue. A trade
 /// strictly through the quote is stronger evidence; neither proves our fill.
 pub fn on_public_trade(&mut self,now_ns:u64,aggressor:AggressorSide,price:Decimal,quantity:Decimal){
  if price<=Decimal::ZERO||quantity<=Decimal::ZERO{return}
  for side in 0..2{
   let relevant=matches!((side,aggressor),(0,AggressorSide::Sell)|(1,AggressorSide::Buy));
   if !relevant{continue}
   for window in self.active[side].iter_mut().flatten(){
    let age=now_ns.saturating_sub(window.start_ns);
    if age<250_000_000||age>WINDOW_NS{continue}
    let quote=window.candidate.price;
    if (side==0&&price<quote)||(side==1&&price>quote){window.through=true}
    if price==quote{window.at_price_volume+=quantity;}
   }
  }
 }

 pub fn evidence(&self,is_buy:bool,level:usize)->OpportunityEvidence{
  let Some(history)=self.history[usize::from(!is_buy)].get(level) else{return OpportunityEvidence::default()};
  let strict_through=history.iter().filter(|o|o.through).count();
  let visible_queue_cleared=history.iter().filter(|o|o.queue_cleared).count();
  let opportunity_count=history.iter().filter(|o|o.through||o.queue_cleared).count();
  let completed_windows=history.len();
  // One observed opportunity is too fragile to permit new exposure.
  let opportunity_rate_proxy=if completed_windows>=MIN_WINDOWS&&opportunity_count>=2{
   Some(Decimal::from(opportunity_count-1)/Decimal::from(completed_windows+2))
  }else{None};
  OpportunityEvidence{completed_windows,strict_through,visible_queue_cleared,opportunity_count,opportunity_rate_proxy}
 }
}

#[derive(Debug,Clone,Copy)]
pub struct QuoteEconomics {
 pub captured_bps:Decimal,
 pub post_trade_markout_bps:Decimal,
 pub maker_entry_fee_bps:Decimal,
 pub taker_exit_fee_bps:Decimal,
 pub exit_slippage_bps:Decimal,
 pub conditional_net_bps:Decimal,
 pub opportunity_weighted_proxy_bps:Option<Decimal>,
 pub admitted:bool,
}

/// Conservative forced-cross exit scenario for a new passive entry. Public
/// opportunity frequency is an admission proxy, never labeled expected PnL.
pub fn assess_quote_economics(is_buy:bool,price:Decimal,fair:Decimal,markout:Decimal,evidence:OpportunityEvidence,maker_fee:Decimal,taker_exit_fee:Decimal,exit_slippage:Decimal,required_profit:Decimal)->QuoteEconomics{
 let captured_bps=if price>Decimal::ZERO&&fair>Decimal::ZERO{(if is_buy{fair-price}else{price-fair})*Decimal::from(10_000)/fair}else{Decimal::ZERO};
 let maker_entry_fee_bps=maker_fee.max(Decimal::ZERO);
 let taker_exit_fee_bps=taker_exit_fee.max(Decimal::ZERO);
 let exit_slippage_bps=exit_slippage.max(Decimal::ZERO);
 let conditional_net_bps=captured_bps+markout-maker_entry_fee_bps-taker_exit_fee_bps-exit_slippage_bps;
 let opportunity_weighted_proxy_bps=evidence.opportunity_rate_proxy.map(|rate|rate*conditional_net_bps);
 let admitted=price>Decimal::ZERO&&fair>Decimal::ZERO&&conditional_net_bps>required_profit.max(Decimal::ZERO)&&opportunity_weighted_proxy_bps.is_some_and(|v|v>Decimal::ZERO);
 QuoteEconomics{captured_bps,post_trade_markout_bps:markout,maker_entry_fee_bps,taker_exit_fee_bps,exit_slippage_bps,conditional_net_bps,opportunity_weighted_proxy_bps,admitted}
}

#[cfg(test)]
mod tests{
 use super::*;
 use std::str::FromStr;
 fn d(v:&str)->Decimal{Decimal::from_str(v).unwrap()}
 #[test]fn adverse_markout_can_be_paid_for_by_a_specific_quote(){
  let e=OpportunityEvidence{opportunity_rate_proxy:Some(d("0.2")),..Default::default()};
  let good=assess_quote_economics(true,d("99.8"),d("100"),d("-10"),e,d("0"),d("2.25"),d("1"),d("1"));
  assert_eq!(good.conditional_net_bps,d("6.75"));assert!(good.admitted);
  let bad=assess_quote_economics(true,d("99.9"),d("100"),d("-10"),e,d("0"),d("2.25"),d("1"),d("1"));
  assert!(!bad.admitted);
  assert!(!assess_quote_economics(true,d("99.8"),d("100"),d("-10"),OpportunityEvidence::default(),d("0"),d("2.25"),d("1"),d("1")).admitted);
 }
 #[test]fn only_relevant_fresh_trade_creates_public_opportunity(){
  let mut model=QuoteOpportunityModel::default();
  for i in 0..8{
   let start=1_000_000_000+i*21_000_000_000;
   model.observe_candidates(start,[Some(QuoteCandidate{price:d("99"),quantity:d("1"),visible_queue_ahead:d("2")}),None,None],[None;3]);
   if i<2{model.on_public_trade(start+300_000_000,AggressorSide::Sell,d("99"),d("3"));}
   model.on_public_trade(start+400_000_000,AggressorSide::Buy,d("98"),d("10"));
  }
  model.observe_candidates(1_000_000_000+8*21_000_000_000,[None;3],[None;3]);
  let e=model.evidence(true,0);assert_eq!(e.completed_windows,8);assert_eq!(e.visible_queue_cleared,2);assert_eq!(e.opportunity_count,2);assert_eq!(e.opportunity_rate_proxy,Some(d("0.1")));
  model.reset();assert_eq!(model.evidence(true,0).completed_windows,0);
 }
}
