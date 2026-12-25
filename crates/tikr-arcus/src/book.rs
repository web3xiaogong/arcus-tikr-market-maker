//! Arcus L2 snapshot/delta splice state.
use std::collections::BTreeMap;
use std::str::FromStr;
use rust_decimal::Decimal;
use serde_json::Value;

/// Parsed state transition for the Arcus aggregated L2 stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookUpdate {
    /// Initial snapshot installed.
    Snapshot { sequence: u64 },
    /// Contiguous delta applied.
    Delta { sequence: u64 },
    /// Older/equal sequence; ignored.
    Duplicate { sequence: u64 },
}

/// A sequence failure that requires pausing quotes and taking a new snapshot.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SequenceError {
    /// A delta arrived before an initial snapshot.
    #[error("delta arrived before snapshot")]
    Unseeded,
    /// A non-contiguous sequence appeared after delta application began.
    #[error("mid-stream sequence gap: expected {expected}, got {actual}")]
    Gap { expected: u64, actual: u64 },
    /// Malformed or missing sequence ID.
    #[error("invalid sequence ID")]
    InvalidSequence,
    /// Price/size level cannot be parsed.
    #[error("invalid price/size level")]
    InvalidLevel,
}

/// L2 state following Arcus' snapshot/delta splice rule.
#[derive(Debug, Default, Clone)]
pub struct BookState {
    bids: BTreeMap<Decimal, Decimal>,
    asks: BTreeMap<Decimal, Decimal>,
    last_sequence: Option<u64>,
    applying_delta: bool,
}

impl BookState {
    /// Apply a subscribed snapshot or channel-data update.
    pub fn apply(&mut self, message: &Value) -> Result<BookUpdate, SequenceError> {
        let kind = message.get("type").and_then(Value::as_str).unwrap_or_default();
        let contents = message.get("contents").ok_or(SequenceError::InvalidLevel)?;
        let sequence = contents.get("lastSequenceId").and_then(Value::as_u64).ok_or(SequenceError::InvalidSequence)?;
        if kind == "subscribed" {
            self.bids.clear();
            self.asks.clear();
            self.apply_levels(contents.get("bids"), true)?;
            self.apply_levels(contents.get("asks"), false)?;
            self.last_sequence = Some(sequence);
            self.applying_delta = false;
            return Ok(BookUpdate::Snapshot { sequence });
        }
        if kind != "channel_data" {
            return Err(SequenceError::InvalidLevel);
        }
        let previous = self.last_sequence.ok_or(SequenceError::Unseeded)?;
        if sequence <= previous {
            return Ok(BookUpdate::Duplicate { sequence });
        }
        // Snapshot is behind the live delta head, so only later deltas require contiguity.
        if self.applying_delta && sequence != previous + 1 {
            return Err(SequenceError::Gap { expected: previous + 1, actual: sequence });
        }
        self.apply_levels(contents.get("bids"), true)?;
        self.apply_levels(contents.get("asks"), false)?;
        self.last_sequence = Some(sequence);
        self.applying_delta = true;
        Ok(BookUpdate::Delta { sequence })
    }

    /// Current last applied per-market sequence.
    pub fn last_sequence(&self) -> Option<u64> { self.last_sequence }

    /// Current best bid.
    pub fn best_bid(&self) -> Option<(Decimal, Decimal)> {
        self.bids.iter().next_back().map(|(p, q)| (*p, *q))
    }

    /// Current best ask.
    pub fn best_ask(&self) -> Option<(Decimal, Decimal)> {
        self.asks.iter().next().map(|(p, q)| (*p, *q))
    }

    /// Current side levels, best-first.
    pub fn levels(&self, bids: bool) -> Vec<(Decimal, Decimal)> {
        if bids { self.bids.iter().rev().map(|(p,q)| (*p,*q)).collect() }
        else { self.asks.iter().map(|(p,q)| (*p,*q)).collect() }
    }

    fn apply_levels(&mut self, value: Option<&Value>, bids: bool) -> Result<(), SequenceError> {
        let levels = value.and_then(Value::as_array).ok_or(SequenceError::InvalidLevel)?;
        for level in levels {
            let pair = level.as_array().ok_or(SequenceError::InvalidLevel)?;
            if pair.len() < 2 { return Err(SequenceError::InvalidLevel); }
            let price = Decimal::from_str(pair[0].as_str().ok_or(SequenceError::InvalidLevel)?).map_err(|_| SequenceError::InvalidLevel)?;
            let size = Decimal::from_str(pair[1].as_str().ok_or(SequenceError::InvalidLevel)?).map_err(|_| SequenceError::InvalidLevel)?;
            let side = if bids { &mut self.bids } else { &mut self.asks };
            if size.is_zero() { side.remove(&price); } else { side.insert(price, size); }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn msg(kind: &str, seq: u64, bids: &str, asks: &str) -> Value {
        serde_json::json!({"type":kind,"contents":{"lastSequenceId":seq,"bids":serde_json::from_str::<Value>(bids).unwrap(),"asks":serde_json::from_str::<Value>(asks).unwrap()}})
    }
    #[test]
    fn accepts_snapshot_splice_then_detects_midstream_gap_and_last_write_wins() {
        let mut b=BookState::default();
        assert_eq!(b.apply(&msg("subscribed",10,r#"[["100","2"]]"#,r#"[["101","3"]]"#)).unwrap(),BookUpdate::Snapshot{sequence:10});
        assert_eq!(b.apply(&msg("channel_data",13,r#"[["100","1"],["100","4"]]"#,r#"[]"#)).unwrap(),BookUpdate::Delta{sequence:13});
        assert_eq!(b.best_bid(),Some((Decimal::from(100),Decimal::from(4))));
        assert_eq!(b.apply(&msg("channel_data",15,r#"[]"#,r#"[]"#)),Err(SequenceError::Gap{expected:14,actual:15}));
    }
    #[test]
    fn zero_removes_and_duplicate_sequence_is_ignored() {
        let mut b=BookState::default();
        b.apply(&msg("subscribed",5,r#"[["100","2"]]"#,r#"[["101","2"]]"#)).unwrap();
        b.apply(&msg("channel_data",6,r#"[["100","0"]]"#,r#"[]"#)).unwrap();
        assert_eq!(b.best_bid(),None);
        assert_eq!(b.apply(&msg("channel_data",6,r#"[["99","9"]]"#,r#"[]"#)).unwrap(),BookUpdate::Duplicate{sequence:6});
    }
}
