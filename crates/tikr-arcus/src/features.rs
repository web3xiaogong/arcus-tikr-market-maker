use std::collections::{HashSet,VecDeque};

use rust_decimal::{prelude::ToPrimitive, Decimal};

/// Taker direction for a public trade. The resulting markout is a flow proxy,
/// not a markout of this account's own fills.
#[derive(Debug, Clone, Copy)]
pub enum AggressorSide {
    Buy,
    Sell,
}

/// Causal short-window volatility and public-flow markout features.
#[derive(Debug, Clone)]
pub struct RollingFeatures {
    max_samples: usize,
    last_mid: Option<Decimal>,
    returns_bps: VecDeque<Decimal>,
    timed_returns_bps: VecDeque<Decimal>,
    timed_sample_mid: Option<Decimal>,
    next_timed_sample_ns: Option<u64>,
    cached_timed_volatility_bps: Option<Decimal>,
    last_timed_refresh_ns: u64,
    pending: VecDeque<(AggressorSide, Decimal)>,
    bid_markouts: VecDeque<Decimal>,
    ask_markouts: VecDeque<Decimal>,
    pending_public_horizons: VecDeque<(AggressorSide,Decimal,u64,bool,bool)>,
    bid_5s_markouts: VecDeque<Decimal>,
    ask_5s_markouts: VecDeque<Decimal>,
    bid_30s_markouts: VecDeque<Decimal>,
    ask_30s_markouts: VecDeque<Decimal>,
    pending_own: VecDeque<(bool,Decimal,u64,String)>,
    own_bid_markouts: VecDeque<Decimal>,
    own_ask_markouts: VecDeque<Decimal>,
    seen_own_trade_ids: HashSet<String>,
    last_event_ns: u64,
}

impl Default for RollingFeatures {
    fn default() -> Self {
        Self::new(32)
    }
}

impl RollingFeatures {
    pub fn new(max_samples: usize) -> Self {
        Self {
            max_samples: max_samples.max(2),
            last_mid: None,
            returns_bps: VecDeque::new(),
            timed_returns_bps: VecDeque::new(),
            timed_sample_mid: None,
            next_timed_sample_ns: None,
            cached_timed_volatility_bps: None,
            last_timed_refresh_ns: 0,
            pending: VecDeque::new(),
            bid_markouts: VecDeque::new(),
            ask_markouts: VecDeque::new(),
            pending_public_horizons: VecDeque::new(),
            bid_5s_markouts: VecDeque::new(),
            ask_5s_markouts: VecDeque::new(),
            bid_30s_markouts: VecDeque::new(),
            ask_30s_markouts: VecDeque::new(),
            pending_own: VecDeque::new(),
            own_bid_markouts: VecDeque::new(),
            own_ask_markouts: VecDeque::new(),
            seen_own_trade_ids: HashSet::new(),
            last_event_ns: 0,
        }
    }

    /// Record a public aggressor trade against the latest causal mid.
    pub fn on_trade(&mut self, side: AggressorSide, mid: Decimal) {
        if mid <= Decimal::ZERO {
            return;
        }
        self.pending.push_back((side, mid));
        while self.pending.len() > self.max_samples {
            self.pending.pop_front();
        }
    }

    /// Track an independent taker sweep against the pre-trade book mid.
    /// An entry signal needs both completed 5s and 30s observations.
    pub fn on_independent_trade_at(&mut self,side:AggressorSide,mid:Decimal,received_ns:u64){
        if mid<=Decimal::ZERO||received_ns==0{return}
        self.pending_public_horizons.push_back((side,mid,received_ns,false,false));
        while self.pending_public_horizons.len()>self.max_samples{self.pending_public_horizons.pop_front();}
    }

    /// Record a book mid and resolve public trade flow against the next observed mid.
    pub fn on_mid(&mut self, mid: Decimal) {
        self.on_mid_at(mid,self.last_event_ns.saturating_add(1));
    }

    /// Record an own account fill. `is_buy` assigns it to the bid/ask quote side;
    /// duplicate venue trade IDs are ignored. Price drift is measured from a
    /// recent book mid, not the fill price: the latter includes spread capture
    /// and would hide adverse selection. Resolve after at least one second.
    pub fn on_account_fill(&mut self,trade_id:&str,is_buy:bool,fill_price:Decimal,received_at_epoch_ns:u64)->bool{
        if trade_id.is_empty()||fill_price<=Decimal::ZERO||!self.seen_own_trade_ids.insert(trade_id.to_owned()){return false}
        if let Some(mid)=self.last_mid.filter(|mid|*mid>Decimal::ZERO&&received_at_epoch_ns.saturating_sub(self.last_event_ns)<=2_000_000_000){
            self.pending_own.push_back((is_buy,mid,received_at_epoch_ns,trade_id.to_owned()));
        }
        true
    }

    /// Drop book-derived context after a sequence gap while preserving own-fill
    /// dedupe and resolved markouts across the resubscription.
    pub fn reset_market_history(&mut self){
        self.last_mid=None;self.returns_bps.clear();self.timed_returns_bps.clear();self.timed_sample_mid=None;self.next_timed_sample_ns=None;self.cached_timed_volatility_bps=None;self.last_timed_refresh_ns=0;self.pending.clear();self.bid_markouts.clear();self.ask_markouts.clear();
        self.pending_public_horizons.clear();self.bid_5s_markouts.clear();self.ask_5s_markouts.clear();self.bid_30s_markouts.clear();self.ask_30s_markouts.clear();
    }

    /// Causal midpoint update using local receive timestamps (epoch nanoseconds).
    /// Exchange delta timestamps are often absent, so caller must not label this
    /// as exchange-to-client latency.
    pub fn on_mid_at(&mut self, mid:Decimal,received_at_epoch_ns:u64) {
        if mid <= Decimal::ZERO {
            return;
        }
        // Sample the last causally observed mid on a one-second clock. Raw
        // book-event returns change units when message frequency changes.
        if received_at_epoch_ns>0 {
            if self.last_event_ns>0&&received_at_epoch_ns.saturating_sub(self.last_event_ns)>10_000_000_000 {
                self.timed_returns_bps.clear();self.timed_sample_mid=None;self.next_timed_sample_ns=None;self.cached_timed_volatility_bps=None;
            }
            if let Some(mut boundary)=self.next_timed_sample_ns {
                while boundary<=received_at_epoch_ns {
                    if let (Some(previous_sample),Some(observed))=(self.timed_sample_mid,self.last_mid) {
                        let ret=(observed-previous_sample)*Decimal::from(10_000)/previous_sample;
                        push_bounded(&mut self.timed_returns_bps,ret,600);
                        self.timed_sample_mid=Some(observed);
                    }
                    boundary=boundary.saturating_add(1_000_000_000);
                }
                self.next_timed_sample_ns=Some(boundary);
            } else {
                self.timed_sample_mid=Some(mid);
                self.next_timed_sample_ns=Some((received_at_epoch_ns/1_000_000_000+1)*1_000_000_000);
            }
            if self.timed_returns_bps.len()>=60&&received_at_epoch_ns.saturating_sub(self.last_timed_refresh_ns)>=5_000_000_000 {
                let values:Vec<f64>=self.timed_returns_bps.iter().filter_map(|value|value.to_f64()).collect();
                let mean=values.iter().sum::<f64>()/values.len() as f64;
                let variance=values.iter().map(|value|(value-mean).powi(2)).sum::<f64>()/values.len() as f64;
                self.cached_timed_volatility_bps=Decimal::from_str_exact(&format!("{:.8}",variance.sqrt())).ok();
                self.last_timed_refresh_ns=received_at_epoch_ns;
            }
        }
        if let Some(previous) = self.last_mid.filter(|p| *p > Decimal::ZERO) {
            let ret = (mid - previous) * Decimal::from(10_000) / previous;
            self.returns_bps.push_back(ret);
            while self.returns_bps.len() > self.max_samples {
                self.returns_bps.pop_front();
            }
        }
        if let Some((side, trade_mid)) = self.pending.pop_front() {
            let move_bps = (mid - trade_mid) * Decimal::from(10_000) / trade_mid;
            match side {
                AggressorSide::Sell => push_bounded(&mut self.bid_markouts, move_bps, self.max_samples),
                AggressorSide::Buy => push_bounded(&mut self.ask_markouts, -move_bps, self.max_samples),
            }
        }
        for (side,trade_mid,trade_ns,done_5s,done_30s) in &mut self.pending_public_horizons {
            let elapsed=received_at_epoch_ns.saturating_sub(*trade_ns);
            let drift=if matches!(side,AggressorSide::Sell){(mid-*trade_mid)*Decimal::from(10_000)/ *trade_mid}else{(*trade_mid-mid)*Decimal::from(10_000)/ *trade_mid};
            if !*done_5s&&elapsed>=5_000_000_000{
                if elapsed<=7_000_000_000{let target=if matches!(side,AggressorSide::Sell){&mut self.bid_5s_markouts}else{&mut self.ask_5s_markouts};push_bounded(target,drift,self.max_samples);}
                *done_5s=true;
            }
            if !*done_30s&&elapsed>=30_000_000_000{
                if elapsed<=32_000_000_000{let target=if matches!(side,AggressorSide::Sell){&mut self.bid_30s_markouts}else{&mut self.ask_30s_markouts};push_bounded(target,drift,self.max_samples);}
                *done_30s=true;
            }
        }
        self.pending_public_horizons.retain(|(_,_,_,_,done)|!*done);
        while self.pending_own.front().is_some_and(|(_,_,fill_ns,_)|received_at_epoch_ns.saturating_sub(*fill_ns)>=1_000_000_000){
            if let Some((is_buy,reference_mid,_,_))=self.pending_own.pop_front(){
                let move_bps=if is_buy{(mid-reference_mid)*Decimal::from(10_000)/reference_mid}else{(reference_mid-mid)*Decimal::from(10_000)/reference_mid};
                if is_buy{push_bounded(&mut self.own_bid_markouts,move_bps,self.max_samples)}else{push_bounded(&mut self.own_ask_markouts,move_bps,self.max_samples)}
            }
        }
        self.last_mid = Some(mid);
        self.last_event_ns=self.last_event_ns.max(received_at_epoch_ns);
    }

    /// Rolling RMS of observed mid returns in basis points.
    pub fn volatility_bps(&self) -> Option<Decimal> {
        if self.returns_bps.len() < 2 {
            return None;
        }
        let mean_square = self
            .returns_bps
            .iter()
            .map(|r| r.to_f64().unwrap_or(0.0).powi(2))
            .sum::<f64>()
            / self.returns_bps.len() as f64;
        Decimal::from_str_exact(&format!("{:.8}", mean_square.sqrt())).ok()
    }

    /// Standard deviation of one-second mid returns, in bps per sqrt(second).
    /// Uses up to ten minutes of samples, warms for one minute, and refreshes
    /// at most every five seconds. This is an engineering volatility scale;
    /// inventory/spread coefficients still require venue-specific calibration.
    pub fn volatility_1s_bps(&self)->Option<Decimal>{self.cached_timed_volatility_bps}
    pub fn volatility_1s_samples(&self)->usize{self.timed_returns_bps.len()}

    /// Use the worse available own-fill or public-flow price drift so one
    /// favorable fill cannot mask adverse public flow on the same quote side.
    pub fn bid_markout_bps(&self) -> Option<Decimal> {
        conservative_markout(&self.own_bid_markouts,&self.bid_markouts)
    }

    /// Conservative ask-side drift with the same evidence rule as bids.
    pub fn ask_markout_bps(&self) -> Option<Decimal> {
        conservative_markout(&self.own_ask_markouts,&self.ask_markouts)
    }

    /// Worse of the completed 5s/30s public-flow means. Samples are independent
    /// sweeps, not repeated trade prints or an estimate of own fill probability.
    pub fn entry_bid_markout_bps(&self)->Option<Decimal>{entry_markout(&self.bid_5s_markouts,&self.bid_30s_markouts)}
    pub fn entry_ask_markout_bps(&self)->Option<Decimal>{entry_markout(&self.ask_5s_markouts,&self.ask_30s_markouts)}
    pub fn entry_bid_samples(&self)->(usize,usize){(self.bid_5s_markouts.len(),self.bid_30s_markouts.len())}
    pub fn entry_ask_samples(&self)->(usize,usize){(self.ask_5s_markouts.len(),self.ask_30s_markouts.len())}

    /// Public-flow proxy only, separate from own-fill marks.
    pub fn public_bid_markout_bps(&self)->Option<Decimal>{mean(&self.bid_markouts)}
    pub fn public_ask_markout_bps(&self)->Option<Decimal>{mean(&self.ask_markouts)}
    pub fn own_bid_markout_samples(&self)->usize{self.own_bid_markouts.len()}
    pub fn own_ask_markout_samples(&self)->usize{self.own_ask_markouts.len()}

    pub fn return_samples(&self) -> usize {
        self.returns_bps.len()
    }

    pub fn bid_markout_samples(&self) -> usize {
        self.bid_markouts.len()
    }

    pub fn ask_markout_samples(&self) -> usize {
        self.ask_markouts.len()
    }
}

fn push_bounded(values: &mut VecDeque<Decimal>, value: Decimal, max: usize) {
    values.push_back(value);
    while values.len() > max {
        values.pop_front();
    }
}

fn mean(values: &VecDeque<Decimal>) -> Option<Decimal> {
    if values.is_empty() {
        None
    } else {
        Some(values.iter().copied().sum::<Decimal>() / Decimal::from(values.len()))
    }
}

fn conservative_markout(own:&VecDeque<Decimal>,public:&VecDeque<Decimal>)->Option<Decimal>{
    match(mean(own),mean(public)){
        (Some(a),Some(b))=>Some(a.min(b)),
        (Some(a),None)=>Some(a),
        (None,Some(b))=>Some(b),
        (None,None)=>None,
    }
}
fn entry_markout(five:&VecDeque<Decimal>,thirty:&VecDeque<Decimal>)->Option<Decimal>{
    if five.len()<3||thirty.len()<3{return None}
    Some(mean(five)?.min(mean(thirty)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    fn d(s: &str) -> Decimal { s.parse().unwrap() }

    #[test]
    fn volatility_and_side_markout_are_from_arriving_events() {
        let mut f = RollingFeatures::new(8);
        f.on_mid(d("100"));
        f.on_mid(d("100.1"));
        f.on_mid(d("100"));
        assert!(f.volatility_bps().unwrap() > Decimal::ZERO);
        f.on_trade(AggressorSide::Sell, d("100"));
        f.on_mid(d("99.9"));
        assert!(f.bid_markout_bps().unwrap() < Decimal::ZERO);
        f.on_trade(AggressorSide::Buy, d("99.9"));
        f.on_mid(d("100"));
        assert!(f.ask_markout_bps().unwrap() < Decimal::ZERO);
    }

    #[test]
    fn absent_samples_stay_unknown() {
        let f = RollingFeatures::default();
        assert!(f.volatility_bps().is_none());
        assert!(f.bid_markout_bps().is_none());
        assert!(f.ask_markout_bps().is_none());
    }

    #[test]
    fn timed_volatility_is_independent_of_book_message_count(){
        let mut sparse=RollingFeatures::default();let mut dense=RollingFeatures::default();
        for second in 1..=70u64 {
            let mid=if second%2==0{d("100.1")}else{d("100")};
            let timestamp=second*1_000_000_000;
            sparse.on_mid_at(mid,timestamp);
            dense.on_mid_at(mid,timestamp);
            for millisecond in 1..10u64{dense.on_mid_at(mid,timestamp+millisecond*1_000_000);}
        }
        assert_eq!(sparse.volatility_1s_samples(),dense.volatility_1s_samples());
        assert_eq!(sparse.volatility_1s_bps(),dense.volatility_1s_bps());
        assert!(sparse.volatility_1s_bps().unwrap()>Decimal::ZERO);
        assert_ne!(sparse.volatility_bps(),dense.volatility_bps());
    }

    #[test]
    fn account_fill_markout_is_deduped_causal_and_takes_priority(){
        let mut f=RollingFeatures::new(8);f.on_mid_at(d("100"),1_000_000_000);
        assert!(f.on_account_fill("own-1",true,d("100"),2_000_000_000));
        assert!(!f.on_account_fill("own-1",true,d("100"),2_000_000_000));
        f.on_trade(AggressorSide::Sell,d("100"));f.on_mid_at(d("99.9"),2_500_000_000);
        assert_eq!(f.own_bid_markout_samples(),0);
        f.on_mid_at(d("100.2"),3_000_000_000);
        assert_eq!(f.own_bid_markout_samples(),1);assert_eq!(f.bid_markout_samples(),1);
        assert!(f.bid_markout_bps().unwrap()<Decimal::ZERO);
        assert!(f.public_bid_markout_bps().unwrap()<Decimal::ZERO);
        f.reset_market_history();assert_eq!(f.own_bid_markout_samples(),1);assert!(!f.on_account_fill("own-1",true,d("100"),4_000_000_000));
    }

    #[test]
    fn own_fill_price_does_not_mask_adverse_mid_move(){
        let mut f=RollingFeatures::new(8);
        f.on_mid_at(d("100"),1_000_000_000);
        assert!(f.on_account_fill("spread-capture",true,d("99.9"),1_100_000_000));
        f.on_mid_at(d("99.95"),2_100_000_000);
        assert!(f.bid_markout_bps().unwrap()<Decimal::ZERO);
    }
    #[test]
    fn entry_flow_needs_independent_completed_5s_and_30s_marks(){
        let mut f=RollingFeatures::new(8);
        for offset in 0..3{f.on_independent_trade_at(AggressorSide::Sell,d("100"),1_000_000_000+offset*100_000_000);}
        f.on_mid_at(d("100.1"),6_300_000_000);
        assert_eq!(f.entry_bid_markout_bps(),None);
        f.on_mid_at(d("100.2"),31_300_000_000);
        assert!(f.entry_bid_markout_bps().is_some_and(|mark|mark>Decimal::ZERO));
        assert_eq!(f.entry_bid_samples(),(3,3));
        assert_eq!(f.entry_ask_markout_bps(),None);
        f.reset_market_history();
        assert_eq!(f.entry_bid_markout_bps(),None);
    }
}
