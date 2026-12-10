use std::{num, time};

const RATE_NUMERATOR: u64 = 5;
const RATE_DENOMINATOR: u64 = 4;
const FIXED_SHIFT: u32 = 32;
const FIXED_ONE: u128 = 1_u128 << FIXED_SHIFT;
const DEFAULT_BURST: num::NonZero<u64> = num::NonZero::<u64>::MIN.saturating_add(9);

/// Connection-local fixed-point token bucket with no synthetic initial instant.
#[derive(Clone)]
pub(crate) struct Pacer {
    updated_at: Option<time::Instant>,
    credit: u64,
    bytes_per_ns: u64,
    ns_per_byte: u64,
    wait_nanos: u64,
    burst: num::NonZero<u64>,
}

impl Pacer {
    pub(crate) fn new(cwnd: u64, srtt: time::Duration, mtu: u64) -> Self {
        let (rate, pace) = Self::rate(cwnd, srtt);
        Self {
            updated_at: None,
            credit: cwnd.min(mtu.saturating_mul(DEFAULT_BURST.get())),
            bytes_per_ns: rate,
            ns_per_byte: pace,
            wait_nanos: 0,
            burst: DEFAULT_BURST,
        }
    }

    pub(crate) fn set_burst(&mut self, burst: num::NonZero<u64>) {
        self.burst = burst;
    }

    pub(crate) fn allows_send(&self, now: time::Instant) -> bool {
        self.wait_nanos == 0
            || self.updated_at.is_none_or(|updated| {
                now.saturating_duration_since(updated).as_nanos() >= u128::from(self.wait_nanos)
            })
    }

    pub(crate) fn release_at(&self) -> Option<time::Instant> {
        self.updated_at?
            .checked_add(time::Duration::from_nanos(self.wait_nanos))
    }

    /// Reprices existing credit at a feedback boundary. This is the only
    /// division-bearing path and is called after a complete ACK/loss batch.
    pub(crate) fn reconfigure(
        &mut self,
        now: time::Instant,
        cwnd: u64,
        srtt: time::Duration,
        mtu: u64,
    ) {
        self.accrue::<true>(now, cwnd, mtu);
        (self.bytes_per_ns, self.ns_per_byte) = Self::rate(cwnd, srtt);
        self.schedule(mtu);
    }

    pub(crate) fn packet_sent(&mut self, bytes: u64, now: time::Instant, cwnd: u64, mtu: u64) {
        self.accrue::<false>(now, cwnd, mtu);
        self.credit = self.credit.saturating_sub(bytes);
        self.schedule(mtu);
    }

    fn accrue<const FEEDBACK: bool>(&mut self, now: time::Instant, cwnd: u64, mtu: u64) {
        if self.updated_at != Some(now) {
            if let Some(updated) = self.updated_at.replace(now) {
                let elapsed = now.saturating_duration_since(updated).as_nanos();
                let earned = elapsed.saturating_mul(u128::from(self.bytes_per_ns)) >> FIXED_SHIFT;
                self.credit = self
                    .credit
                    .saturating_add(earned.min(u128::from(u64::MAX)) as u64);
            }
        } else if !FEEDBACK {
            return;
        }
        let capacity = cwnd.min(mtu.saturating_mul(self.burst.get()));
        self.credit = self.credit.min(capacity);
    }

    fn schedule(&mut self, bytes: u64) {
        let missing = bytes.saturating_sub(self.credit);
        if missing == 0 {
            self.wait_nanos = 0;
            return;
        }
        let fixed = u128::from(missing).saturating_mul(u128::from(self.ns_per_byte));
        self.wait_nanos = ((fixed.saturating_add(FIXED_ONE - 1)) >> FIXED_SHIFT)
            .clamp(1, u128::from(u64::MAX)) as u64;
    }

    fn rate(cwnd: u64, srtt: time::Duration) -> (u64, u64) {
        let bytes = u128::from(cwnd)
            .saturating_mul(u128::from(RATE_NUMERATOR))
            .max(1);
        let nanos = srtt
            .as_nanos()
            .max(1)
            .saturating_mul(u128::from(RATE_DENOMINATOR));
        let (Some(bytes), Some(nanos)) = (
            num::NonZero::<u128>::new(bytes),
            num::NonZero::<u128>::new(nanos),
        ) else {
            return (1, u64::MAX);
        };
        let bytes = bytes.get();
        let nanos = nanos.get();
        let rate = (bytes.saturating_mul(FIXED_ONE) / nanos).clamp(1, u128::from(u64::MAX)) as u64;
        let pace = nanos
            .saturating_mul(FIXED_ONE)
            .div_ceil(bytes)
            .clamp(1, u128::from(u64::MAX)) as u64;
        (rate, pace)
    }
}

const _: () = assert!(std::mem::size_of::<Pacer>() <= 56);
