pub mod numbers;
pub(crate) mod pacer;
pub(crate) mod pmtud;
pub(crate) mod reno;

use o3::base::time::Amount;
use std::{cmp::Ordering, ops::ControlFlow, time};

use crate::conn::Timing;

pub(crate) const GRANULARITY: time::Duration = time::Duration::from_millis(1);

pub(crate) const INITIAL_RTT: time::Duration = time::Duration::from_millis(333);

pub(crate) const PACKET_THRESHOLD: u64 = 3;

#[derive(Clone)]
pub struct RttTracker {
    pub(crate) latest_rtt: Option<time::Duration>,
    pub min_rtt: Option<time::Duration>,
    pub smoothed_rtt: Option<time::Duration>,
    pub(crate) rttvar: time::Duration,
}

impl Default for RttTracker {
    fn default() -> Self {
        Self {
            latest_rtt: None,
            min_rtt: None,
            smoothed_rtt: None,
            rttvar: Amount::<2>::average(time::Duration::ZERO, INITIAL_RTT),
        }
    }
}

impl RttTracker {
    /// Breaks on the first sample to reset the caller's pre-sample loss streaks.
    pub(crate) fn update(
        &mut self,
        sample: time::Duration,
        delay: time::Duration,
    ) -> ControlFlow<()> {
        let min_rtt = self.min_rtt.map_or(sample, |prior| prior.min(sample));
        let adjusted = match Self::difference(sample, delay) {
            (Ordering::Equal | Ordering::Greater, adjusted) if adjusted >= min_rtt => adjusted,
            _ => sample,
        };
        let prior = self.smoothed_rtt;
        let (smoothed, variance, result) = match prior {
            None => (
                adjusted,
                Amount::<2>::average(time::Duration::ZERO, adjusted),
                ControlFlow::Break(()),
            ),
            Some(prev) => (
                Amount::<8>::average(prev, adjusted),
                Amount::<4>::average(self.rttvar, Self::difference(prev, adjusted).1),
                ControlFlow::Continue(()),
            ),
        };
        self.latest_rtt = Some(sample);
        self.min_rtt = Some(min_rtt);
        self.smoothed_rtt = Some(smoothed);
        self.rttvar = variance;
        result
    }

    /// Orders the operands once and retains the borrow when normalizing nanoseconds.
    fn difference(left: time::Duration, right: time::Duration) -> (Ordering, time::Duration) {
        let order = left.cmp(&right);
        let (larger, smaller) = if order == Ordering::Less {
            (right, left)
        } else {
            (left, right)
        };
        let secs = larger.as_secs() - smaller.as_secs();
        let left = larger.subsec_nanos();
        let right = smaller.subsec_nanos();
        let value = if left >= right {
            time::Duration::new(secs, left - right)
        } else {
            time::Duration::new(secs - 1, 1_000_000_000 - (right - left))
        };
        (order, value)
    }

    pub(crate) fn try_pto(&self, max_ack: time::Duration) -> Result<time::Duration, Timing> {
        let smoothed = self.smoothed_rtt.unwrap_or(INITIAL_RTT);
        let variance = Timing::try_mul(self.rttvar, 4)?.max(GRANULARITY);
        let period = Timing::try_add(smoothed, variance)?;
        Timing::try_add(period, max_ack)
    }

    /// Computes floor(9x/8) as x + floor(x/8), checking only the final sum.
    pub(crate) fn try_delay(&self) -> Result<time::Duration, Timing> {
        let smoothed = self.smoothed_rtt.unwrap_or(INITIAL_RTT);
        let latest = self.latest_rtt.unwrap_or(smoothed);
        let max_rtt = if smoothed > latest { smoothed } else { latest };
        let extra = Amount::<8>::average(time::Duration::ZERO, max_rtt);
        Ok(Timing::try_add(max_rtt, extra)?.max(GRANULARITY))
    }
}
