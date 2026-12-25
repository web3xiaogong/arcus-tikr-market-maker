use std::collections::{HashMap,HashSet};
use rust_decimal::Decimal;
use rust_decimal::prelude::Signed;
use thiserror::Error;

/// Order state from the Arcus asynchronous lifecycle.
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum OrderPhase { PendingNew, Acknowledged, Open, PartiallyFilled, PendingModify, PendingCancel, Filled, Canceled, Rejected, Unknown }

/// Per-order conservative inventory/exposure record.
#[derive(Debug,Clone)]
pub struct Exposure {
    /// Caller-generated unique ID, used before server acknowledgement.
    pub client_id:String,
    /// Server assigned order ID, once known.
    pub order_id:Option<String>,
    /// Signed direction: bid is positive, ask is negative.
    pub signed_remaining:Decimal,
    /// Original quantity.
    pub original:Decimal,
    /// Cumulative authoritative fills.
    pub filled:Decimal,
    /// Pending replacement size that may also become live.
    pub replacement_remaining:Option<Decimal>,
    /// Current asynchronous exchange state.
    pub phase:OrderPhase,
}
impl Exposure {
    fn possible_remaining(&self)->Decimal {
        if matches!(self.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected){return Decimal::ZERO;}
        let current=(self.original-self.filled).max(Decimal::ZERO);
        current.max(self.replacement_remaining.unwrap_or(Decimal::ZERO))
    }
    fn possible_signed(&self)->Decimal { self.signed_remaining.signum()*self.possible_remaining() }
}

/// Error raised when an event cannot be linked to an order.
#[derive(Debug,Error,PartialEq,Eq)]
pub enum LedgerError {
    /// Unknown client/server ID; no blind retry should follow.
    #[error("unmatched order event; state must remain unknown")]
    Unmatched,
    /// Fill has invalid non-positive size or price.
    #[error("invalid fill price/size")]
    InvalidFill,
}

/// Fill used by deterministic offline scenarios.
#[derive(Debug,Clone)]
pub struct PaperFill {
    /// Client ID or server order ID.
    pub order_ref:String,
    /// Venue trade ID used for exactly-once accounting.
    pub trade_id:String,
    /// Exact base quantity.
    pub quantity:Decimal,
    /// Exact execution price.
    pub price:Decimal,
    /// Actual quoted fee amount in USD (positive is paid).
    pub fee_paid:Decimal,
    /// Arcus realized cash PnL for the closed portion of this fill, including
    /// the fee allocated to that closed portion.
    pub closed_pnl:Option<Decimal>,
    /// Buy direction.
    pub is_buy:bool,
}

/// Order ledger and cash PnL using authoritative net position plus worst-case live exposure.
#[derive(Debug,Default)]
pub struct OrderLedger {
    orders:HashMap<String,Exposure>,
    seen_trade_ids:HashSet<String>,
    confirmed_position:Option<Decimal>,
    average_entry:Decimal,
    realized_gross:Decimal,
    fees_paid:Decimal,
    funding_net:Decimal,
}
impl OrderLedger {
    /// Seed inventory from a venue-confirmed position snapshot.
    pub fn confirm_position(&mut self, net_position:Decimal, average_entry:Decimal) {
        self.confirmed_position=Some(net_position);
        self.average_entry=if net_position.is_zero(){Decimal::ZERO}else{average_entry};
    }
    /// Whether current position came from an authoritative venue snapshot/reconciliation.
    pub fn position_is_confirmed(&self)->bool { self.confirmed_position.is_some() }
    /// Current confirmed net position; None means unknown.
    pub fn net_position(&self)->Option<Decimal>{self.confirmed_position}
    /// Add a local order intent before send; it is counted as possible full exposure immediately.
    pub fn register_intent(&mut self, client_id:String, signed_quantity:Decimal) {
        self.orders.insert(client_id.clone(),Exposure{client_id,order_id:None,signed_remaining:signed_quantity,original:signed_quantity.abs(),filled:Decimal::ZERO,replacement_remaining:None,phase:OrderPhase::PendingNew});
    }
    /// Install a venue-confirmed open remainder while retaining known cumulative
    /// fills and the stable client/server identity across REST reconciliations.
    pub fn confirm_open_remainder(&mut self,client_id:String,order_id:String,signed_remaining:Decimal,previous:Option<&Exposure>){
        let filled=previous.map(|old|old.filled).unwrap_or(Decimal::ZERO);
        let remaining=signed_remaining.abs();
        let phase=if filled>Decimal::ZERO{OrderPhase::PartiallyFilled}else{OrderPhase::Open};
        self.orders.insert(client_id.clone(),Exposure{client_id,order_id:Some(order_id),signed_remaining,original:filled+remaining,filled,replacement_remaining:None,phase});
    }
    /// Record transport ACK only. ACK is not OPEN or FILL.
    pub fn acknowledge(&mut self, client_id:&str, order_id:Option<String>) -> Result<(),LedgerError> {
        let o=self.orders.get_mut(client_id).ok_or(LedgerError::Unmatched)?;
        o.order_id=order_id;o.phase=OrderPhase::Acknowledged;Ok(())
    }
    /// Change in-flight order state. Terminal state releases the unfilled reservation.
    pub fn order_event(&mut self, client_id:&str, status:&str, replacement_qty:Option<Decimal>) -> Result<(),LedgerError> {
        let o=self.orders.get_mut(client_id).ok_or(LedgerError::Unmatched)?;
        match status.to_ascii_uppercase().as_str() {
            "ACK"|"ACKNOWLEDGED"=>o.phase=OrderPhase::Acknowledged,
            "OPEN"|"RESTING"=>{if let Some(replacement)=o.replacement_remaining.take(){o.original=o.filled+replacement;o.signed_remaining=o.signed_remaining.signum()*o.original;}o.phase=OrderPhase::Open;},
            "PARTIALLY_FILLED"|"PARTIAL_FILL"=>o.phase=OrderPhase::PartiallyFilled,
            "PENDING_MODIFY"|"MODIFY_ACKNOWLEDGED"=>{o.phase=OrderPhase::PendingModify;if let Some(q)=replacement_qty{o.replacement_remaining=Some(q.max(Decimal::ZERO));}},
            "PENDING_CANCEL"|"CANCEL_ACKNOWLEDGED"=>o.phase=OrderPhase::PendingCancel,
            "FILLED"=>{o.phase=OrderPhase::Filled;o.filled=o.original;o.replacement_remaining=None;},
            "MODIFY_CANCELED"=>{o.phase=OrderPhase::PendingModify;},
            "CANCELED"|"CANCELLED"=>{if o.replacement_remaining.is_some(){o.phase=OrderPhase::PendingModify;}else{o.phase=OrderPhase::Canceled;}},
            "REJECTED"=>{o.phase=OrderPhase::Rejected;o.replacement_remaining=None;},
            _=>o.phase=OrderPhase::Unknown,
        }
        Ok(())
    }
    /// Mark a request whose response was lost as UNKNOWN, retaining its full possible exposure.
    pub fn mark_unknown(&mut self, client_id:&str) -> Result<(),LedgerError> {
        let o=self.orders.get_mut(client_id).ok_or(LedgerError::Unmatched)?;
        o.phase=OrderPhase::Unknown; Ok(())
    }
    /// Begin a replace while reserving the greater of old and new possible remaining sizes.
    pub fn begin_modify(&mut self, client_id:&str, new_remaining:Decimal)->Result<(),LedgerError>{
        let o=self.orders.get_mut(client_id).ok_or(LedgerError::Unmatched)?;
        o.phase=OrderPhase::PendingModify;o.replacement_remaining=Some(new_remaining.max(Decimal::ZERO));Ok(())
    }
    /// Restore the known old order after a definitive modify rejection.
    pub fn restore_after_modify_rejection(&mut self,client_id:&str)->Result<(),LedgerError>{
        let o=self.orders.get_mut(client_id).ok_or(LedgerError::Unmatched)?;
        o.replacement_remaining=None;
        o.phase=if o.filled>=o.original{OrderPhase::Filled}else if o.filled>Decimal::ZERO{OrderPhase::PartiallyFilled}else{OrderPhase::Open};
        Ok(())
    }
    /// Apply a real/simulated fill exactly once by venue trade ID.
    pub fn apply_fill(&mut self, fill:PaperFill)->Result<bool,LedgerError>{
        if fill.quantity<=Decimal::ZERO||fill.price<=Decimal::ZERO{return Err(LedgerError::InvalidFill);}
        if self.confirmed_position.is_none()||!self.orders.contains_key(&fill.order_ref){return Err(LedgerError::Unmatched);}
        if !self.seen_trade_ids.insert(fill.trade_id.clone()){return Ok(false);}
        let o=self.orders.get_mut(&fill.order_ref).ok_or(LedgerError::Unmatched)?;
        o.filled=(o.filled+fill.quantity).min(o.original);
        if o.filled>=o.original { o.phase=OrderPhase::Filled; o.replacement_remaining=None; }
        else { o.phase=OrderPhase::PartiallyFilled; }
        let Some(mut pos)=self.confirmed_position else { self.seen_trade_ids.remove(&fill.trade_id); return Err(LedgerError::Unmatched); };
        let signed=if fill.is_buy {fill.quantity}else{-fill.quantity};
        let same_side=pos.is_zero()||pos.signum()==signed.signum();
        if same_side {
            let new_abs=pos.abs()+signed.abs();
            self.average_entry=if new_abs.is_zero(){Decimal::ZERO}else{(self.average_entry*pos.abs()+fill.price*signed.abs())/new_abs};
        } else {
            let closed=pos.abs().min(signed.abs());
            let estimated_gross=closed*pos.signum()*(fill.price-self.average_entry);
            let gross_for_cash=if let Some(closed_pnl)=fill.closed_pnl {
                let allocated_fee=fill.fee_paid*closed/fill.quantity;
                closed_pnl+allocated_fee
            }else{estimated_gross};
            self.realized_gross+=gross_for_cash;
            let next=pos+signed;
            if next.is_zero(){self.average_entry=Decimal::ZERO;}
            else if next.signum()!=pos.signum(){self.average_entry=fill.price;}
        }
        pos+=signed;self.confirmed_position=Some(pos);self.fees_paid+=fill.fee_paid;
        Ok(true)
    }
    /// Add authoritative funding cash flow; positive is received.
    pub fn add_funding(&mut self, amount:Decimal){self.funding_net+=amount;}
    /// Cash PnL from realized fills, actual fees and funding only.
    pub fn realized_cash_pnl(&self)->Decimal{self.realized_gross-self.fees_paid+self.funding_net}
    /// True only when no unresolved orders may still fill.
    pub fn reconciled(&self)->bool{self.orders.values().all(|o|!matches!(o.phase,OrderPhase::PendingNew|OrderPhase::Acknowledged|OrderPhase::PendingModify|OrderPhase::PendingCancel|OrderPhase::Unknown))}
    /// Preserve ambiguous prior intents that were not proven terminal by a new
    /// open-order snapshot. Absence from `openOrders` alone is not a receipt.
    pub fn retain_unknown(&mut self,old:&Exposure){
      if !self.orders.contains_key(&old.client_id){let mut retained=old.clone();retained.phase=OrderPhase::Unknown;self.orders.insert(retained.client_id.clone(),retained);}
    }
    /// Keep terminal IDs available for delayed account events without reserving exposure.
    pub fn retain_terminal(&mut self,old:&Exposure){
      if matches!(old.phase,OrderPhase::Filled|OrderPhase::Canceled|OrderPhase::Rejected)
        && !self.orders.contains_key(&old.client_id){self.orders.insert(old.client_id.clone(),old.clone());}
    }
    /// Preserve local exactly-once accounting across an authoritative position/order refresh.
    pub fn retain_accounting_from(&mut self,old:&OrderLedger){self.seen_trade_ids.extend(old.seen_trade_ids.iter().cloned());self.realized_gross=old.realized_gross;self.fees_paid=old.fees_paid;self.funding_net=old.funding_net;}
    pub fn mark_trade_seen(&mut self,trade_id:String){self.seen_trade_ids.insert(trade_id);}
    pub fn has_seen_trade(&self,trade_id:&str)->bool{self.seen_trade_ids.contains(trade_id)}
    /// Summed potential absolute quantity by order side, including pending and UNKNOWN orders.
    pub fn possible_signed_orders(&self)->Decimal{self.orders.values().map(Exposure::possible_signed).sum()}
    /// Potential positive-side order quantity.
    pub fn possible_bids(&self)->Decimal{self.orders.values().filter(|o|o.signed_remaining>Decimal::ZERO).map(Exposure::possible_remaining).sum()}
    /// Potential negative-side order quantity.
    pub fn possible_asks(&self)->Decimal{self.orders.values().filter(|o|o.signed_remaining<Decimal::ZERO).map(Exposure::possible_remaining).sum()}
    /// Worst-case long net quantity if all buys fill and asks do not.
    pub fn worst_long(&self)->Option<Decimal>{self.confirmed_position.map(|p|p+self.possible_bids())}
    /// Worst-case short net quantity if all sells fill and bids do not.
    pub fn worst_short(&self)->Option<Decimal>{self.confirmed_position.map(|p|p-self.possible_asks())}
    /// All current intents, including unresolved ones.
    pub fn exposures(&self)->impl Iterator<Item=&Exposure>{self.orders.values()}
}

/// Hard risk limits applied before the order-send boundary.
#[derive(Debug,Clone)]
pub struct RiskLimits {
    /// Maximum notional per quote.
    pub max_quote_notional:Decimal,
    /// Maximum absolute worst-case inventory notional.
    pub max_inventory_notional:Decimal,
    /// Maximum daily realized loss magnitude.
    pub max_daily_loss:Decimal,
    /// Per-order maximum for explicitly labeled, unmeasured passive probes.
    pub max_probe_notional:Decimal,
    /// Conservative account-level daily loss ceiling allocated to passive probes.
    pub max_probe_daily_loss:Decimal,
    /// Separate per-order notional allowance for chunked emergency exits.
    pub max_exit_notional:Decimal,
    /// A configured upper-bound fee model exists for unknown-fill probes.
    pub probe_costs_budgeted:bool,
    /// Whether actual account-level fees have been confirmed.
    pub account_fees_confirmed:bool,
    /// Whether authoritative reconciliation is current.
    pub reconciled:bool,
    /// Whether an explicit live authorization object is present.
    pub live_authorized:bool,
}
/// Reasons the send boundary rejects a quote.
#[derive(Debug,Clone,PartialEq,Eq)]
pub enum SendBlock { LiveDisabled, AuthorizationMissing, FeesUnknown, ReconciliationUnknown, PositionUnknown, QuoteLimit, ProbeBudgetLimit, InventoryLimit, DailyLossLimit, NegativeNetEv, InvalidOrder, ReduceOnlyWouldIncrease }
#[derive(Debug,Clone,Copy,PartialEq,Eq)]
pub enum OrderPurpose { ProfitQuote, BoundedPassiveProbe, PassiveInventoryExit, ReduceOnlyExit }
/// Final risk admission for a specific signed request, including side and reduce-only semantics.
pub fn admit_order(limits:&RiskLimits,ledger:&OrderLedger,is_buy:bool,reduce_only:bool,price:Decimal,qty:Decimal,edge_bps:Decimal,daily_pnl:Decimal)->Result<(),SendBlock>{
    admit_order_for(limits,ledger,is_buy,reduce_only,price,qty,Some(edge_bps),daily_pnl,if reduce_only{OrderPurpose::ReduceOnlyExit}else{OrderPurpose::ProfitQuote})
}
pub fn admit_order_for(limits:&RiskLimits,ledger:&OrderLedger,is_buy:bool,reduce_only:bool,price:Decimal,qty:Decimal,edge_bps:Option<Decimal>,daily_pnl:Decimal,purpose:OrderPurpose)->Result<(),SendBlock>{
    admit_order_replacing(limits,ledger,is_buy,reduce_only,price,qty,edge_bps,daily_pnl,purpose,None)
}
/// Admit an ALO replacement without counting its own current remainder twice.
pub fn admit_order_replacing(limits:&RiskLimits,ledger:&OrderLedger,is_buy:bool,reduce_only:bool,price:Decimal,qty:Decimal,edge_bps:Option<Decimal>,daily_pnl:Decimal,purpose:OrderPurpose,replacing:Option<&str>)->Result<(),SendBlock>{
    if !limits.live_authorized{return Err(SendBlock::AuthorizationMissing);}
    if !limits.reconciled||!ledger.reconciled(){return Err(SendBlock::ReconciliationUnknown);}
    let Some(pos)=ledger.net_position() else{return Err(SendBlock::PositionUnknown);};
    if price<=Decimal::ZERO||qty<=Decimal::ZERO{return Err(SendBlock::InvalidOrder);}
    if purpose==OrderPurpose::ReduceOnlyExit&&!reduce_only{return Err(SendBlock::InvalidOrder);}
    if reduce_only {
        if purpose!=OrderPurpose::ReduceOnlyExit{return Err(SendBlock::InvalidOrder);}
        let reduces=(pos>Decimal::ZERO&&!is_buy)||(pos<Decimal::ZERO&&is_buy);
        if !reduces||qty>pos.abs(){return Err(SendBlock::ReduceOnlyWouldIncrease);}
        if price*qty>limits.max_exit_notional{return Err(SendBlock::QuoteLimit);}
        return Ok(());
    }
    if purpose==OrderPurpose::PassiveInventoryExit{
        if edge_bps.is_some(){return Err(SendBlock::InvalidOrder)}
        if !((pos>Decimal::ZERO&&!is_buy)||(pos<Decimal::ZERO&&is_buy)){return Err(SendBlock::ReduceOnlyWouldIncrease)}
        let outstanding=if is_buy{ledger.possible_bids()}else{ledger.possible_asks()};
        let replaced=replacing.and_then(|id|ledger.exposures().find(|order|order.client_id==id&&matches!(order.phase,OrderPhase::Open|OrderPhase::PartiallyFilled)));
        let replacing_remaining=replaced.map(Exposure::possible_remaining).unwrap_or(Decimal::ZERO);
        let requested_remaining=qty-replaced.map(|order|order.filled).unwrap_or(Decimal::ZERO);
        if requested_remaining<=Decimal::ZERO{return Err(SendBlock::InvalidOrder)}
        if requested_remaining+outstanding-replacing_remaining>pos.abs(){return Err(SendBlock::ReduceOnlyWouldIncrease)}
        if price*requested_remaining>limits.max_quote_notional.min(limits.max_exit_notional){return Err(SendBlock::QuoteLimit)}
        return Ok(());
    }
    if price*qty>limits.max_quote_notional{return Err(SendBlock::QuoteLimit);}
    match purpose {
      OrderPurpose::ProfitQuote=>{
        if !limits.account_fees_confirmed{return Err(SendBlock::FeesUnknown);}
        if edge_bps.is_none_or(|edge|edge<=Decimal::ZERO){return Err(SendBlock::NegativeNetEv);}
      },
      OrderPurpose::BoundedPassiveProbe=>{
        if edge_bps.is_some()||!limits.probe_costs_budgeted{return Err(SendBlock::FeesUnknown);}
        if price*qty>limits.max_probe_notional||daily_pnl<=-limits.max_probe_daily_loss||daily_pnl<=-limits.max_daily_loss{return Err(SendBlock::ProbeBudgetLimit);}
      },
      OrderPurpose::PassiveInventoryExit=>return Err(SendBlock::InvalidOrder),
      OrderPurpose::ReduceOnlyExit=>return Err(SendBlock::InvalidOrder),
    }
    let worst=if is_buy{pos+ledger.possible_bids()+qty}else{pos-ledger.possible_asks()-qty};
    if worst.abs()*price>limits.max_inventory_notional{return Err(SendBlock::InventoryLimit);}
    if daily_pnl<=-limits.max_daily_loss{return Err(SendBlock::DailyLossLimit);}
    Ok(())
}
/// Central order-send gate; the signing layer is not reachable if this fails.
pub fn allow_send(limits:&RiskLimits,ledger:&OrderLedger,price:Decimal,qty:Decimal,edge_bps:Decimal,daily_pnl:Decimal)->Result<(),SendBlock>{
    admit_order(limits,ledger,true,false,price,qty,edge_bps,daily_pnl)?;
    Err(SendBlock::LiveDisabled)
}

#[cfg(test)]
mod tests{
 use super::*;
 fn d(v:i64)->Decimal{Decimal::from(v)}
 fn ds(v:&str)->Decimal{v.parse().unwrap()}
 #[test] fn ack_unknown_and_partial_keep_only_remaining_inventory(){let mut l=OrderLedger::default();l.confirm_position(Decimal::ZERO,Decimal::ZERO);l.register_intent("c1".into(),d(4));l.acknowledge("c1",Some("o1".into())).unwrap();assert_eq!(l.worst_long(),Some(d(4)));assert_eq!(l.order_event("c1","PARTIALLY_FILLED",None),Ok(()));let f=PaperFill{order_ref:"c1".into(),trade_id:"t1".into(),quantity:d(1),price:d(100),fee_paid:d(0),closed_pnl:None,is_buy:true};assert!(l.apply_fill(f.clone()).unwrap());assert!(!l.apply_fill(f).unwrap());assert_eq!(l.net_position(),Some(d(1)));assert_eq!(l.worst_long(),Some(d(4)));l.mark_unknown("c1").unwrap();assert_eq!(l.worst_long(),Some(d(4)));}
 #[test] fn negative_or_missing_live_evidence_fails_closed(){let mut l=OrderLedger::default();let limits=RiskLimits{max_quote_notional:d(1000),max_inventory_notional:d(10000),max_daily_loss:d(10),max_probe_notional:d(25),max_probe_daily_loss:d(5),max_exit_notional:d(250),probe_costs_budgeted:true,account_fees_confirmed:false,reconciled:false,live_authorized:false};assert_eq!(allow_send(&limits,&l,d(100),d(1),d(1),d(0)),Err(SendBlock::AuthorizationMissing));}
 #[test] fn fill_updates_realized_cash_pnl_with_actual_fee(){let mut l=OrderLedger::default();l.confirm_position(d(1),d(100));l.register_intent("ask".into(),-d(1));assert!(l.apply_fill(PaperFill{order_ref:"ask".into(),trade_id:"sell1".into(),quantity:d(1),price:d(102),fee_paid:d(1),closed_pnl:None,is_buy:false}).unwrap());assert_eq!(l.realized_cash_pnl(),d(1));assert_eq!(l.net_position(),Some(Decimal::ZERO));}
 #[test] fn arcus_closed_pnl_corrects_rounded_position_average_without_double_charging_fee(){
    let mut l=OrderLedger::default();
    l.confirm_position(Decimal::ZERO,Decimal::ZERO);
    l.register_intent("open-1".into(),-ds("0.168692"));
    l.apply_fill(PaperFill{order_ref:"open-1".into(),trade_id:"open-1-fill".into(),quantity:ds("0.168692"),price:ds("88.873"),fee_paid:Decimal::ZERO,closed_pnl:Some(Decimal::ZERO),is_buy:false}).unwrap();
    // Arcus positions frames round the average to the market tick between fills.
    l.confirm_position(ds("-0.168692"),ds("88.873"));
    l.register_intent("open-2".into(),-ds("0.112466"));
    l.apply_fill(PaperFill{order_ref:"open-2".into(),trade_id:"open-2-fill".into(),quantity:ds("0.112466"),price:ds("88.875"),fee_paid:Decimal::ZERO,closed_pnl:Some(Decimal::ZERO),is_buy:false}).unwrap();
    l.confirm_position(ds("-0.281158"),ds("88.873"));
    l.register_intent("timeout-exit".into(),ds("0.281158"));
    l.apply_fill(PaperFill{order_ref:"timeout-exit".into(),trade_id:"timeout-exit-fill".into(),quantity:ds("0.281158"),price:ds("88.88"),fee_paid:ds("0.005322725"),closed_pnl:Some(ds("-0.007065899")),is_buy:true}).unwrap();
    assert_eq!(l.realized_cash_pnl(),ds("-0.007065899"));
    assert_eq!(l.net_position(),Some(Decimal::ZERO));
 }
 #[test] fn authorized_reduce_only_exit_is_admitted_after_daily_loss_stop(){let mut l=OrderLedger::default();l.confirm_position(d(1),d(100));let limits=RiskLimits{max_quote_notional:d(50),max_inventory_notional:d(1000),max_daily_loss:d(10),max_probe_notional:d(25),max_probe_daily_loss:d(5),max_exit_notional:d(250),probe_costs_budgeted:true,account_fees_confirmed:true,reconciled:true,live_authorized:true};assert_eq!(admit_order(&limits,&l,false,true,d(90),d(1),d(-5),d(-11)),Ok(()));assert_eq!(admit_order(&limits,&l,true,true,d(110),d(1),d(1),d(-11)),Err(SendBlock::ReduceOnlyWouldIncrease));}
 #[test] fn reduce_only_risk_exit_remains_available_when_fee_snapshot_is_unknown(){let mut l=OrderLedger::default();l.confirm_position(d(1),d(100));let limits=RiskLimits{max_quote_notional:d(1000),max_inventory_notional:d(1000),max_daily_loss:d(10),max_probe_notional:d(25),max_probe_daily_loss:d(5),max_exit_notional:d(250),probe_costs_budgeted:true,account_fees_confirmed:false,reconciled:true,live_authorized:true};assert_eq!(admit_order(&limits,&l,false,true,d(90),d(1),d(-5),d(-11)),Ok(()));assert_eq!(admit_order(&limits,&l,false,false,d(90),d(1),d(5),Decimal::ZERO),Err(SendBlock::FeesUnknown));}
 #[test] fn bounded_probe_has_unknown_ev_and_stops_at_explicit_budget(){let mut l=OrderLedger::default();l.confirm_position(Decimal::ZERO,Decimal::ZERO);let limits=RiskLimits{max_quote_notional:d(100),max_inventory_notional:d(100),max_daily_loss:d(20),max_probe_notional:d(25),max_probe_daily_loss:d(5),max_exit_notional:d(100),probe_costs_budgeted:true,account_fees_confirmed:false,reconciled:true,live_authorized:true};assert_eq!(admit_order_for(&limits,&l,true,false,d(100),Decimal::new(3,1),None,Decimal::ZERO,OrderPurpose::BoundedPassiveProbe),Err(SendBlock::ProbeBudgetLimit));assert_eq!(admit_order_for(&limits,&l,true,false,d(100),Decimal::new(1,1),None,Decimal::ZERO,OrderPurpose::BoundedPassiveProbe),Ok(()));assert_eq!(admit_order_for(&limits,&l,true,false,d(100),Decimal::new(1,1),None,d(-5),OrderPurpose::BoundedPassiveProbe),Err(SendBlock::ProbeBudgetLimit));assert_eq!(admit_order_for(&limits,&l,true,false,d(100),Decimal::new(1,1),Some(d(1)),Decimal::ZERO,OrderPurpose::BoundedPassiveProbe),Err(SendBlock::FeesUnknown));}
 #[test] fn passive_inventory_exit_counts_other_orders_but_not_its_replaced_remainder(){
    let mut l=OrderLedger::default();l.confirm_position(d(1),d(100));
    l.confirm_open_remainder("existing".into(),"order-1".into(),Decimal::new(-4,1),None);
    let limits=RiskLimits{max_quote_notional:d(100),max_inventory_notional:d(100),max_daily_loss:d(10),max_probe_notional:d(25),max_probe_daily_loss:d(5),max_exit_notional:d(100),probe_costs_budgeted:false,account_fees_confirmed:false,reconciled:true,live_authorized:true};
    let purpose=OrderPurpose::PassiveInventoryExit;
    assert_eq!(admit_order_for(&limits,&l,false,false,d(100),Decimal::new(7,1),None,d(-20),purpose),Err(SendBlock::ReduceOnlyWouldIncrease));
    assert_eq!(admit_order_replacing(&limits,&l,false,false,d(100),Decimal::new(7,1),None,d(-20),purpose,Some("existing")),Ok(()));
    assert_eq!(admit_order_replacing(&limits,&l,false,false,d(100),Decimal::new(11,1),None,d(-20),purpose,Some("existing")),Err(SendBlock::ReduceOnlyWouldIncrease));
    assert_eq!(admit_order_for(&limits,&l,true,false,d(100),Decimal::new(1,1),None,d(-20),purpose),Err(SendBlock::ReduceOnlyWouldIncrease));
    assert!(l.apply_fill(PaperFill{order_ref:"existing".into(),trade_id:"fill-1".into(),quantity:Decimal::new(1,1),price:d(100),fee_paid:Decimal::ZERO,closed_pnl:None,is_buy:false}).unwrap());
    assert_eq!(l.net_position(),Some(Decimal::new(9,1)));
    assert_eq!(admit_order_replacing(&limits,&l,false,false,d(100),Decimal::new(8,1),None,d(-20),purpose,Some("existing")),Ok(()));
    assert_eq!(admit_order_replacing(&limits,&l,false,false,d(100),d(2),None,d(-20),purpose,Some("existing")),Err(SendBlock::ReduceOnlyWouldIncrease));
 }
 #[test] fn unresolved_unknown_order_blocks_submission_but_known_open_counts_as_risk(){let mut l=OrderLedger::default();l.confirm_position(Decimal::ZERO,Decimal::ZERO);l.register_intent("c".into(),d(1));l.order_event("c","OPEN",None).unwrap();assert!(l.reconciled());assert_eq!(l.possible_bids(),d(1));l.mark_unknown("c").unwrap();assert!(!l.reconciled());}
 #[test] fn modify_cancelled_keeps_old_and_replacement_exposure_until_new_open(){let mut l=OrderLedger::default();l.confirm_position(Decimal::ZERO,Decimal::ZERO);l.register_intent("c".into(),d(10));l.order_event("c","OPEN",None).unwrap();l.begin_modify("c",d(5)).unwrap();l.order_event("c","MODIFY_CANCELED",None).unwrap();assert_eq!(l.possible_bids(),d(10));assert!(!l.reconciled());l.order_event("c","OPEN",None).unwrap();assert_eq!(l.possible_bids(),d(5));assert!(l.reconciled());}
  #[test] fn retained_terminal_order_stays_correlatable_without_reserving_exposure(){let mut l=OrderLedger::default();l.register_intent("client".into(),-d(2));l.acknowledge("client",Some("server".into())).unwrap();l.order_event("client","FILLED",None).unwrap();let old=l.exposures().next().unwrap().clone();let mut next=OrderLedger::default();next.confirm_position(Decimal::ZERO,Decimal::ZERO);next.retain_terminal(&old);let retained=next.exposures().next().unwrap();assert_eq!(retained.client_id,"client");assert_eq!(retained.order_id.as_deref(),Some("server"));assert_eq!(retained.phase,OrderPhase::Filled);assert_eq!(next.possible_asks(),Decimal::ZERO);assert!(next.reconciled());}
 #[test] fn rest_open_remainder_keeps_cumulative_fill_and_stable_identity(){let mut old=OrderLedger::default();old.confirm_position(Decimal::ZERO,Decimal::ZERO);old.register_intent("client".into(),d(10));old.acknowledge("client",Some("server".into())).unwrap();old.order_event("client","OPEN",None).unwrap();old.apply_fill(PaperFill{order_ref:"client".into(),trade_id:"fill".into(),quantity:d(3),price:d(100),fee_paid:Decimal::ZERO,closed_pnl:None,is_buy:true}).unwrap();let previous=old.exposures().next().unwrap();let mut next=OrderLedger::default();next.confirm_position(d(3),d(100));next.confirm_open_remainder("client".into(),"server".into(),d(7),Some(previous));let kept=next.exposures().next().unwrap();assert_eq!(kept.filled,d(3));assert_eq!(kept.original,d(10));assert_eq!(kept.order_id.as_deref(),Some("server"));assert_eq!(kept.phase,OrderPhase::PartiallyFilled);assert_eq!(next.possible_bids(),d(7));}
}
