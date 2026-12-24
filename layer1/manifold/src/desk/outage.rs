use crate::desk;
use dope::timer;
use std::num;

/// a peer that is down: pauses grow with the outage, and are jittered
pub struct Outage {
    since: timer::Tick,
    share: num::NonZeroU32,
}

impl Outage {
    pub const fn new(since: timer::Tick, random: u32) -> Self {
        use std::num::NonZeroI32;
        Self {
            since,
            share: NonZeroI32::MIN
                .cast_unsigned()
                .saturating_add(random & i32::MAX as u32),
        }
    }

    pub fn next(&self, law: desk::Retry, begun: timer::Tick) -> timer::Due {
        let half = begun.ns().saturating_sub(self.since.ns()) / 2_000_000;
        begun.after(self.scale(half.max(law.base.get()).min(law.cap.get())))
    }

    pub fn limit(&self, law: desk::Retry) -> timer::Span {
        self.scale(law.limit.get())
    }

    fn scale(&self, ms: u64) -> timer::Span {
        let product = u128::from(ms) * u128::from(self.share.get());
        timer::Span::ms((product >> 32) as u64)
    }
}

const _: () = assert!(size_of::<Outage>() == 16);
