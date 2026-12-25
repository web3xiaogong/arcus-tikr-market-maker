use rust_decimal::{prelude::ToPrimitive, Decimal};

#[derive(Debug, Clone, serde::Deserialize)]
pub struct ExpansionWindow {
    pub id: String,
    pub start_epoch_ns: u64,
    pub end_epoch_ns: u64,
    /// Realized cash PnL after actual fees, funding and exits.
    pub realized_net_pnl: Decimal,
    pub actual_fee_reconciled: bool,
    pub fills_reconciled: bool,
    pub position_reconciled: bool,
    pub volume_reconciled: bool,
    pub frozen_out_of_sample: bool,
    pub fill_count: u64,
    pub max_drawdown: Decimal,
}

#[derive(Debug, Clone)]
pub struct ExpansionDecision {
    pub admitted: bool,
    pub candidate_cap_notional: Option<Decimal>,
    pub lower_confidence_bound: Option<f64>,
    pub reason: String,
}

/// Increase a risk cap by at most 25% after independent, complete positive-net windows.
/// The result is a candidate only; caller authorization and all live order gates still apply.
pub fn evaluate_expansion(
    windows: &[ExpansionWindow],
    current_cap: Decimal,
    hard_cap: Decimal,
    max_window_drawdown: Decimal,
) -> ExpansionDecision {
    if current_cap <= Decimal::ZERO || hard_cap < current_cap {
        return reject("invalid current or hard risk cap");
    }
    if windows.len() < 3 {
        return reject("requires at least three independent OOS windows");
    }
    let mut ordered = windows.to_vec();
    ordered.sort_by_key(|w| w.start_epoch_ns);
    for (i, window) in ordered.iter().enumerate() {
        if window.id.is_empty() || window.start_epoch_ns >= window.end_epoch_ns {
            return reject("window identity or time range is invalid");
        }
        if i > 0 && ordered[i - 1].end_epoch_ns > window.start_epoch_ns {
            return reject("OOS windows overlap");
        }
        if !window.frozen_out_of_sample
            || !window.actual_fee_reconciled
            || !window.fills_reconciled
            || !window.position_reconciled
            || !window.volume_reconciled
            || window.fill_count == 0
        {
            return reject("a window lacks frozen OOS, actual fee/fill/position/volume reconciliation");
        }
        if window.realized_net_pnl <= Decimal::ZERO {
            return reject("a window has non-positive realized net cash PnL");
        }
        if window.max_drawdown > max_window_drawdown {
            return reject("a window exceeds the drawdown limit");
        }
    }
    let values: Vec<f64> = ordered.iter().filter_map(|w| w.realized_net_pnl.to_f64()).collect();
    if values.len() != ordered.len() { return reject("PnL value is outside numeric range"); }
    let mean = values.iter().sum::<f64>() / values.len() as f64;
    let variance = values.iter().map(|x| (x - mean).powi(2)).sum::<f64>() / (values.len() - 1) as f64;
    // Two-sided 95% Student-t critical values by degrees of freedom. Use the
    // nearest more conservative bucket for larger samples; never substitute a
    // normal z score for the small windows used by this first gate.
    let df = values.len() - 1;
    let t_critical = match df {
        0 | 1 => return reject("requires at least three independent OOS windows"),
        2 => 4.303,
        3 => 3.182,
        4 => 2.776,
        5 => 2.571,
        6 => 2.447,
        7 => 2.365,
        8 => 2.306,
        9 => 2.262,
        10 => 2.228,
        11 => 2.201,
        12 => 2.179,
        13 => 2.160,
        14 => 2.145,
        15 => 2.131,
        16 => 2.120,
        17 => 2.110,
        18 => 2.101,
        19 => 2.093,
        20..=24 => 2.064,
        25..=30 => 2.042,
        31..=40 => 2.021,
        41..=60 => 2.000,
        61..=120 => 1.980,
        _ => 1.960,
    };
    let lower = mean - t_critical * variance.sqrt() / (values.len() as f64).sqrt();
    if lower <= 0.0 {
        return ExpansionDecision { admitted:false, candidate_cap_notional:None, lower_confidence_bound:Some(lower), reason:format!("95% two-sided Student-t lower confidence bound is not positive (n={}, df={}, t={t_critical})", values.len(), df) };
    }
    let candidate=(current_cap*Decimal::new(125,2)).min(hard_cap);
    if candidate<=current_cap {
        return ExpansionDecision { admitted:false, candidate_cap_notional:None, lower_confidence_bound:Some(lower), reason:"hard cap leaves no expansion headroom".into() };
    }
    ExpansionDecision { admitted:true, candidate_cap_notional:Some(candidate), lower_confidence_bound:Some(lower), reason:format!("candidate cap passed independent net-PnL and reconciliation gates using 95% two-sided Student-t (n={}, df={}, t={t_critical}); candidate only, no active-policy promotion", values.len(), df) }
}

fn reject(reason:&str)->ExpansionDecision{ExpansionDecision{admitted:false,candidate_cap_notional:None,lower_confidence_bound:None,reason:reason.into()}}

#[cfg(test)]
mod tests {
    use super::*;
    fn window(id:&str,start:u64,pnl:i64)->ExpansionWindow{ExpansionWindow{id:id.into(),start_epoch_ns:start,end_epoch_ns:start+10,realized_net_pnl:Decimal::from(pnl),actual_fee_reconciled:true,fills_reconciled:true,position_reconciled:true,volume_reconciled:true,frozen_out_of_sample:true,fill_count:10,max_drawdown:Decimal::from(5)}}
    #[test]fn positive_independent_windows_produce_bounded_candidate(){let w=vec![window("a",0,10),window("b",20,12),window("c",40,11)];let d=evaluate_expansion(&w,Decimal::from(100),Decimal::from(1000),Decimal::from(10));assert!(d.admitted);assert_eq!(d.candidate_cap_notional,Some(Decimal::from(125)));assert!(d.reason.contains("Student-t (n=3, df=2, t=4.303)"));}
    #[test]fn negative_missing_or_overlapping_evidence_never_expands(){let mut w=vec![window("a",0,10),window("b",20,12),window("c",40,11)];w[1].realized_net_pnl=Decimal::from(-1);assert!(!evaluate_expansion(&w,Decimal::from(100),Decimal::from(1000),Decimal::from(10)).admitted);w[1].realized_net_pnl=Decimal::from(12);w[1].actual_fee_reconciled=false;assert!(!evaluate_expansion(&w,Decimal::from(100),Decimal::from(1000),Decimal::from(10)).admitted);w[1].actual_fee_reconciled=true;w[1].start_epoch_ns=5;assert!(!evaluate_expansion(&w,Decimal::from(100),Decimal::from(1000),Decimal::from(10)).admitted);}
    #[test]fn confidence_bound_must_be_positive(){let w=vec![window("a",0,1),window("b",20,100),window("c",40,2)];assert!(!evaluate_expansion(&w,Decimal::from(100),Decimal::from(1000),Decimal::from(1000)).admitted);}
}
