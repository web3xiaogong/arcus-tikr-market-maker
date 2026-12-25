use rust_decimal::Decimal;

/// Price/size level in exact exchange decimal units.
#[derive(Debug,Clone,Copy)]
pub struct DepthLevel { /// Price.
 pub price:Decimal, /// Aggregate visible size.
 pub size:Decimal }
/// Provenance of a fee assumption.
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum FeeProvenance { /// Public venue fee table, research assumption only.
 PublicTableAssumption, /// Explicit synthetic pressure-test input.
 StressAssumption, /// Explicit configured conservative fee ceiling, not account-confirmed.
 ConfiguredUpperBound, /// Account-specific API readback.
 AccountConfirmed, /// Missing; cannot admit live sends.
 Unknown }
/// Cost inputs, all rates are basis points of traded notional.
#[derive(Debug,Clone)]
pub struct CostModel {
 /// Maker fee bps; current public table may say zero, but account tier can differ.
 pub maker_fee_bps:Decimal,
 /// Provenance for maker and taker rates.
 pub fee_provenance:FeeProvenance,
 /// Taker fee bps paid on an aggressive exit.
 pub taker_exit_fee_bps:Decimal,
 /// Expected probability [0,1] that inventory exit must cross.
 pub taker_exit_probability:Decimal,
 /// Expected exit slippage bps, conditional on crossing.
 pub exit_slippage_bps:Decimal,
 /// Required net edge after expected costs.
 pub required_profit_bps:Decimal,
 /// Extra volatility cushion multiplier, dimensionless.
 pub volatility_buffer_multiple:Decimal,
 /// Estimated conditional fill probability [0,1] for this quote.
 pub fill_probability:Decimal,
}
/// Multi-level public book and account state used by the Arcus adaptive policy.
#[derive(Debug,Clone)]
pub struct AdaptiveInput {
 /// Best-first visible bid levels.
 pub bids:Vec<DepthLevel>,
 /// Best-first visible ask levels.
 pub asks:Vec<DepthLevel>,
 /// Prior mid used for short-horizon price change in basis points.
 pub prior_mid:Option<Decimal>,
 /// External reference price after basis calibration, if healthy.
 pub calibrated_reference:Option<Decimal>,
 /// Confirmed signed net position; None means account state is unknown.
 pub confirmed_position:Option<Decimal>,
 /// All live/inflight buy quantity still capable of filling.
 pub possible_bid_quantity:Decimal,
 /// All live/inflight sell quantity still capable of filling.
 pub possible_ask_quantity:Decimal,
 /// Realized net cash PnL for current UTC risk window.
 pub daily_cash_pnl:Decimal,
 /// One-second mid-return standard deviation in bps/sqrt(second); callers
 /// using another sampling scale must recalibrate the quote coefficients.
 pub volatility_bps:Option<Decimal>,
 /// Bid-side conditional markout in bps; negative means bid fills were followed by down moves.
 pub bid_markout_bps:Option<Decimal>,
 /// Ask-side conditional markout in bps; negative means ask fills were followed by up moves.
 pub ask_markout_bps:Option<Decimal>,
}
/// One proposed passive quote; a missing side means that side failed its edge or inventory gate.
#[derive(Debug,Clone)]
pub struct SideQuote { /// Limit price.
 pub price:Decimal, /// Base quantity.
 pub quantity:Decimal, /// Expected net bps after modeled costs.
 pub expected_net_bps:Option<Decimal>, /// None means fill probability and expected EV are unknown.
 pub size_scale:Decimal, /// Inventory preference in bps, reported separately from economic EV.
 pub inventory_preference_bps:Decimal, /// This side would reduce current inventory if it fills.
 pub inventory_reduction_candidate:bool }
/// Complete adaptive quote decision.
#[derive(Debug,Clone)]
pub struct QuoteDecision {
 /// Weighted multi-level microprice.
 pub microprice:Decimal,
 /// Fair price after short trend and calibrated external reference.
 pub fair_price:Decimal,
 /// Signed normalized confirmed inventory in [-1,1].
 pub inventory_ratio:Decimal,
 /// Short return trend in bps.
 pub trend_bps:Decimal,
 /// Bid quote.
 pub bid:Option<SideQuote>,
 /// Ask quote.
 pub ask:Option<SideQuote>,
 /// Explanation when a side is withheld.
 pub bid_block:Option<String>,
 /// Explanation when a side is withheld.
 pub ask_block:Option<String>,
}
/// Small, interpretable Arcus quote policy; no action is sent to an exchange.
#[derive(Debug,Clone)]
pub struct AdaptiveMm {
 /// Top-level tick size used for signing; price tiers still constrain accepted prices.
 pub tick_size:Decimal,
 /// Actual size quantum from Arcus market metadata, distinct from min quantity.
 pub step_size:Decimal,
 /// Optional price-tier tick ladder (inclusive upper price and tick).
 pub tick_tiers:Vec<(Option<Decimal>,Decimal)>,
 /// Minimum size accepted by Arcus.
 pub min_quantity:Decimal,
 /// Minimum order notional accepted by Arcus.
 pub min_notional:Decimal,
 /// Maximum quote notional per side.
 pub max_quote_notional:Decimal,
 /// Maximum absolute worst-case inventory notional.
 pub inventory_cap_notional:Decimal,
 /// Maximum daily realized loss.
 pub daily_loss_limit:Decimal,
 /// Dimensionless inventory risk coefficient.
 pub inventory_skew_k:Decimal,
 /// Markout magnitude that halves side quantity, bps.
 pub toxicity_scale_bps:Decimal,
 /// Base notional for each side.
 pub base_quote_notional:Decimal,
 /// Queue model fill probability (conservative replay should use lower bound).
 pub fill_probability:Decimal,
 /// Preserve priced passive candidates when fill probability is unknown. The
 /// caller must label these BoundedPassiveProbe and apply separate hard limits.
 pub allow_unmeasured_probe:bool,
 /// Current public table / account-specific fee model.
 pub costs:CostModel,
}
impl AdaptiveMm {
 /// Compute separate ALO-style bid/ask suggestions from one market/account state.
 pub fn quote(&self,input:&AdaptiveInput)->QuoteDecision {
    let no=|reason:&str| QuoteDecision{microprice:Decimal::ZERO,fair_price:Decimal::ZERO,inventory_ratio:Decimal::ZERO,trend_bps:Decimal::ZERO,bid:None,ask:None,bid_block:Some(reason.into()),ask_block:Some(reason.into())};
    let (Some(bb),Some(ba))=(input.bids.first(),input.asks.first()) else{return no("book missing")};
    if self.tick_size<=Decimal::ZERO||self.inventory_cap_notional<=Decimal::ZERO||bb.price<=Decimal::ZERO||ba.price<=bb.price{return no("invalid market state")};
    let mut micro_sum=Decimal::ZERO;let mut micro_weight=Decimal::ZERO;let mut bid_depth=Decimal::ZERO;let mut ask_depth=Decimal::ZERO;
    let n=input.bids.len().min(input.asks.len()).min(8);
    for i in 0..n {
      let b=input.bids[i];let a=input.asks[i];if b.size<=Decimal::ZERO||a.size<=Decimal::ZERO{continue}
      let denom=b.size+a.size;let micro=(b.size*a.price+a.size*b.price)/denom;
      let weight=Decimal::ONE/Decimal::from(i+1);micro_sum+=micro*weight;micro_weight+=weight;
      bid_depth+=b.size*weight;ask_depth+=a.size*weight;
    }
    if micro_weight.is_zero(){return no("empty depth")};
    let micro=micro_sum/micro_weight;
    let mid=(bb.price+ba.price)/Decimal::from(2);
    let trend=input.prior_mid.filter(|v|*v>Decimal::ZERO).map(|p|(mid-p)*Decimal::from(10_000)/p).unwrap_or(Decimal::ZERO);
    let imbalance=if bid_depth+ask_depth>Decimal::ZERO{(bid_depth-ask_depth)/(bid_depth+ask_depth)}else{Decimal::ZERO};
    let mut fair=micro+mid*trend*Decimal::new(2,1)/Decimal::from(10_000)+mid*imbalance*Decimal::new(5,2)/Decimal::from(10_000);
    if let Some(reference)=input.calibrated_reference.filter(|r|*r>Decimal::ZERO){fair=(fair+reference)/Decimal::from(2);}
    let Some(pos)=input.confirmed_position else {
      return QuoteDecision{microprice:micro,fair_price:fair,inventory_ratio:Decimal::ZERO,trend_bps:trend,bid:None,ask:None,bid_block:Some("authoritative net position unavailable".into()),ask_block:Some("authoritative net position unavailable".into())};
    };
    let inv_ratio=(pos*fair/self.inventory_cap_notional).max(-Decimal::ONE).min(Decimal::ONE);
    let Some(volatility_bps)=input.volatility_bps else {
      return QuoteDecision{microprice:micro,fair_price:fair,inventory_ratio:inv_ratio,trend_bps:trend,bid:None,ask:None,bid_block:Some("rolling volatility unavailable".into()),ask_block:Some("rolling volatility unavailable".into())};
    };
    // This is a first-power engineering skew in the supplied volatility scale,
    // not the finite-horizon A-S variance formula or calibrated GLFT solution.
    let reservation=fair-fair*inv_ratio*self.inventory_skew_k*volatility_bps/Decimal::from(10_000);
    let exit_cost=self.costs.taker_exit_probability*(self.costs.taker_exit_fee_bps+self.costs.exit_slippage_bps);
    let fixed_cost=self.costs.maker_fee_bps+exit_cost+self.costs.required_profit_bps;
    let vol_buffer=volatility_bps.max(Decimal::ZERO)*self.costs.volatility_buffer_multiple;
    let (bid,bid_block)=self.side(true,fair,reservation,bb.price,ba.price,inv_ratio,input,input.bid_markout_bps,fixed_cost,vol_buffer);
    let (ask,ask_block)=self.side(false,fair,reservation,bb.price,ba.price,inv_ratio,input,input.ask_markout_bps,fixed_cost,vol_buffer);
    QuoteDecision{microprice:micro,fair_price:fair,inventory_ratio:inv_ratio,trend_bps:trend,bid,ask,bid_block,ask_block}
 }
 fn side(&self,buy:bool,fair:Decimal,reservation:Decimal,bid_touch:Decimal,ask_touch:Decimal,inv:Decimal,input:&AdaptiveInput,markout:Option<Decimal>,fixed:Decimal,vol:Decimal)->(Option<SideQuote>,Option<String>){
    let Some(markout)=markout else{return(None,Some(if buy{"bid-side public-flow markout unavailable"}else{"ask-side public-flow markout unavailable"}.into()))};
    let adverse=(-markout).max(Decimal::ZERO);
    let half=fixed+vol+adverse;
    let raw=if buy{reservation*(Decimal::ONE-half/Decimal::from(10_000))}else{reservation*(Decimal::ONE+half/Decimal::from(10_000))};
    let tick=self.tick_for_price(raw);
    let scaled=if buy{(raw/tick).floor()*tick}else{(raw/tick).ceil()*tick};
    let price=if buy{scaled.min(ask_touch-tick)}else{scaled.max(bid_touch+tick)};
    if price<=Decimal::ZERO{return(None,Some("invalid post-only price".into()))}
    let toxicity_scale=(Decimal::ONE/(Decimal::ONE+adverse/self.toxicity_scale_bps.max(Decimal::ONE))).max(Decimal::new(1,1));
    let inventory_scale=if buy{Decimal::ONE-inv*Decimal::new(8,1)}else{Decimal::ONE+inv*Decimal::new(8,1)};
    let scale=inventory_scale.max(Decimal::new(1,1)).min(Decimal::from(18))*toxicity_scale;
    let notional=(self.base_quote_notional*scale).min(self.max_quote_notional);
    if self.step_size<=Decimal::ZERO{return(None,Some("Arcus size step is unknown".into()))}
    let qty=(notional/price/self.step_size).floor()*self.step_size;
    if qty<self.min_quantity||qty*price<self.min_notional{return(None,Some("minimum order size/notional after risk scaling".into()))}
    let fill_p=self.fill_probability.min(Decimal::ONE).max(Decimal::ZERO);
    // Economic edge is measured against fair value. Reservation-price skew is a
    // risk preference and can never turn a below-fair exit into positive EV.
    let captured=if buy{(fair-price)*Decimal::from(10_000)/fair}else{(price-fair)*Decimal::from(10_000)/fair};
    // Entry and exit costs are conditional on an entry fill. An unfilled quote
    // has zero trading PnL; charging its exit cost unconditionally biases the
    // comparison between quote distances with different fill probabilities.
    let net=if fill_p.is_zero(){if !self.allow_unmeasured_probe{return(None,Some("queue fill probability unmeasured".into()))}None}else{Some(fill_p*(captured-adverse-self.costs.maker_fee_bps-exit_cost_for(&self.costs)))};
    let position=input.confirmed_position.unwrap_or(Decimal::ZERO);
    let reduction_capacity=if buy&&position<Decimal::ZERO{(-position-input.possible_bid_quantity).max(Decimal::ZERO)}else if !buy&&position>Decimal::ZERO{(position-input.possible_ask_quantity).max(Decimal::ZERO)}else{Decimal::ZERO};
    let inventory_reduction_candidate=reduction_capacity>Decimal::ZERO;
    let qty=if inventory_reduction_candidate{qty.min((reduction_capacity/self.step_size).floor()*self.step_size)}else{qty};
    if qty<self.min_quantity||qty*price<self.min_notional{return(None,Some("minimum order size/notional after inventory-reduction cap".into()))}
    if net.is_some_and(|value|value<=Decimal::ZERO)&&!inventory_reduction_candidate{return(None,Some("modeled net EV is non-positive".into()))}
    let worst=match input.confirmed_position{Some(p)=>if buy{p+input.possible_bid_quantity+qty}else{p-input.possible_ask_quantity-qty},None=>return(None,Some("confirmed position missing".into()))};
    if !inventory_reduction_candidate&&worst.abs()*price>self.inventory_cap_notional{return(None,Some("worst-case inventory cap".into()))}
    if input.daily_cash_pnl<=-self.daily_loss_limit&&!inventory_reduction_candidate{return(None,Some("daily loss stop".into()))}
    let inventory_preference_bps=if fair.is_zero(){Decimal::ZERO}else{(reservation-fair)*Decimal::from(10_000)/fair};
    (Some(SideQuote{price,quantity:qty,expected_net_bps:net,size_scale:scale,inventory_preference_bps,inventory_reduction_candidate}),if net.is_some_and(|value|value<=Decimal::ZERO){Some("inventory-reduction candidate; fair-value net EV is non-positive; profit sender must withhold".into())}else if net.is_none(){Some("bounded passive probe; fill probability and expected EV UNKNOWN".into())}else{None})
 }
 fn tick_for_price(&self,price:Decimal)->Decimal{
   self.tick_tiers.iter().find_map(|(upper,tick)|if upper.map(|limit|price<=limit).unwrap_or(true){Some(*tick)}else{None}).filter(|t|*t>Decimal::ZERO).unwrap_or(self.tick_size)
 }
 /// Keep existing quote while its price remains within a two-tick hysteresis band.
 pub fn keep_or_reprice(&self,current:Decimal,target:Decimal)->bool{
    current>Decimal::ZERO&&(current-target).abs()<self.tick_size*Decimal::from(2)
 }
}
fn exit_cost_for(c:&CostModel)->Decimal{c.taker_exit_probability*(c.taker_exit_fee_bps+c.exit_slippage_bps)}

#[cfg(test)]
mod tests{
 use super::*;
 fn d(s:&str)->Decimal{s.parse().unwrap()}
 fn model()->AdaptiveMm{AdaptiveMm{tick_size:d("0.1"),step_size:d("0.0001"),tick_tiers:vec![],min_quantity:d("0.0001"),min_notional:d("5"),max_quote_notional:d("100"),inventory_cap_notional:d("5000"),daily_loss_limit:d("10"),inventory_skew_k:d("2"),toxicity_scale_bps:d("5"),base_quote_notional:d("50"),fill_probability:d("0.8"),allow_unmeasured_probe:false,costs:CostModel{maker_fee_bps:d("0"),fee_provenance:FeeProvenance::PublicTableAssumption,taker_exit_fee_bps:d("2.25"),taker_exit_probability:d("0.1"),exit_slippage_bps:d("1"),required_profit_bps:d("0.5"),volatility_buffer_multiple:d("0.5"),fill_probability:d("0.8")}}}
 fn input(pos:Decimal)->AdaptiveInput{let p=d("83950");AdaptiveInput{bids:vec![DepthLevel{price:p-d("0.1"),size:d("0.8")},DepthLevel{price:p-d("0.2"),size:d("0.6")}],asks:vec![DepthLevel{price:p,size:d("0.3")},DepthLevel{price:p+d("0.1"),size:d("0.5")}],prior_mid:Some(p),calibrated_reference:None,confirmed_position:Some(pos),possible_bid_quantity:Decimal::ZERO,possible_ask_quantity:Decimal::ZERO,daily_cash_pnl:Decimal::ZERO,volatility_bps:Some(d("4")),bid_markout_bps:Some(Decimal::ZERO),ask_markout_bps:Some(Decimal::ZERO)}}
 #[test]fn long_skews_bid_farther_and_ask_closer_heavier_than_flat(){let m=model();let flat=m.quote(&input(Decimal::ZERO));let long=m.quote(&input(d("0.01")));assert!(long.bid.as_ref().unwrap().price<flat.bid.as_ref().unwrap().price);assert!(long.ask.as_ref().unwrap().price<flat.ask.as_ref().unwrap().price);assert!(long.ask.as_ref().unwrap().quantity>flat.ask.as_ref().unwrap().quantity);}
 #[test]fn short_inventory_reverses_reservation_and_size_skew(){let m=model();let flat=m.quote(&input(Decimal::ZERO));let short=m.quote(&input(d("-0.01")));assert!(short.bid.as_ref().unwrap().price>flat.bid.as_ref().unwrap().price);assert!(short.ask.as_ref().unwrap().price>flat.ask.as_ref().unwrap().price);assert!(short.bid.as_ref().unwrap().quantity>flat.bid.as_ref().unwrap().quantity);}
 #[test]fn toxic_side_widens_and_shrinks_without_killing_other_side(){let m=model();let mut i=input(Decimal::ZERO);i.bid_markout_bps=Some(d("-10"));let q=m.quote(&i);assert!(q.bid.as_ref().unwrap().price<m.quote(&input(Decimal::ZERO)).bid.unwrap().price);assert!(q.bid.as_ref().unwrap().quantity<m.quote(&input(Decimal::ZERO)).bid.unwrap().quantity);assert!(q.ask.is_some());}
 #[test]fn worst_case_open_inventory_suppresses_only_risk_side(){let m=model();let mut i=input(d("0.06"));i.possible_bid_quantity=d("0.0002");let q=m.quote(&i);assert!(q.bid.is_none());assert!(q.ask.as_ref().is_some_and(|a|a.inventory_reduction_candidate&&a.expected_net_bps.is_some_and(|v|v<Decimal::ZERO)));assert!(q.ask_block.as_deref().unwrap_or("").contains("fair-value net EV is non-positive"));}
 #[test]fn unknown_position_or_unmeasured_features_never_quotes_unlabeled_profit(){let m=model();let mut i=input(Decimal::ZERO);i.confirmed_position=None;assert!(m.quote(&i).bid.is_none());i=input(Decimal::ZERO);i.volatility_bps=None;assert!(m.quote(&i).bid.is_none());i=input(Decimal::ZERO);i.bid_markout_bps=None;assert!(m.quote(&i).bid.is_none());i=input(Decimal::ZERO);let mut unmeasured=m.clone();unmeasured.fill_probability=Decimal::ZERO;assert!(unmeasured.quote(&i).bid.is_none());unmeasured.allow_unmeasured_probe=true;let probe=unmeasured.quote(&i);assert!(probe.bid.as_ref().is_some_and(|q|q.expected_net_bps.is_none()));assert!(probe.bid_block.as_deref().unwrap_or("").contains("EV UNKNOWN"));}
 #[test]fn two_tick_hysteresis_preserves_nearby_price(){let m=model();assert!(m.keep_or_reprice(d("100"),d("100.1")));assert!(!m.keep_or_reprice(d("100"),d("100.3")));}
 #[test]fn expected_trading_pnl_scales_with_entry_fill_probability(){let mut m=model();m.fill_probability=Decimal::ONE;let full=m.quote(&input(Decimal::ZERO)).bid.unwrap().expected_net_bps.unwrap();m.fill_probability=d("0.5");let half=m.quote(&input(Decimal::ZERO)).bid.unwrap().expected_net_bps.unwrap();assert!((half*Decimal::from(2)-full).abs()<d("0.000000000000000000000000001"));}
 #[test]fn inventory_reservation_never_masquerades_as_positive_fair_value_ev(){let m=model();let i=input(d("0.05"));let q=m.quote(&i);let inv_ratio=(d("0.05")*q.fair_price/d("5000")).min(Decimal::ONE);let reservation=q.fair_price-q.fair_price*inv_ratio*d("2")*d("4")/d("10000");assert!(reservation<q.fair_price);let ask=q.ask.unwrap();assert!(ask.price<q.fair_price);assert!(ask.inventory_reduction_candidate);assert!(ask.expected_net_bps.unwrap()<Decimal::ZERO);}
 #[test]fn order_size_is_quantized_to_market_step_and_tick_tiers(){let mut m=model();m.step_size=d("0.0003");m.tick_tiers=vec![(Some(d("84000")),d("0.1")),(None,d("0.5"))];let q=m.quote(&input(Decimal::ZERO));let side=q.bid.unwrap();let units=side.quantity/d("0.0003");assert_eq!(units,units.floor());assert!(crate::decimal_units(side.quantity,m.step_size).is_ok());assert_eq!(side.price/d("0.1"),(side.price/d("0.1")).floor());let signer=crate::ArcusSigner::from_seed_hex(&"00".repeat(32)).unwrap();let payload=crate::PlacePayload{address:"0xabcdefabcdefabcdefabcdefabcdefabcdefabcd".into(),account_index:0,client_id:Some("strategy-unit-check".into()),timestamp_ns:1_700_000_000_000_000_000,good_til_time_micros:4_102_444_800_000_000,market_id:1,price:side.price,quantity:side.quantity,tick_size:d("0.1"),step_size:m.step_size,side:0,tif:3,reduce_only:false};assert!(signer.sign_place(&payload).is_ok());}
}
