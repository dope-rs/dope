use std::{mem, num::NonZero};

use crate::proto::datagram;

pub(crate) const BASE_PMTU: u64 = 1200;
pub(crate) const DEFAULT_MAX_PMTU: u64 = 1500;
pub(crate) const MAX_PMTU: u64 = 65_527;
const MAX_PROBES_PER_SIZE: NonZero<u8> = NonZero::<u8>::MIN.saturating_add(2);
const SEARCH_DONE_INTERVAL: u64 = 4;

#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Probe(NonZero<u16>);

type Maximum = datagram::Size<MAX_PMTU>;

impl Probe {
    pub(crate) const fn get(self) -> usize {
        self.0.get() as usize
    }
}

impl From<Probe> for NonZero<u16> {
    fn from(probe: Probe) -> Self {
        probe.0
    }
}

pub(crate) struct Pmtud {
    upper_bound: u64,
    attempts: NonZero<u8>,
}

impl Pmtud {
    pub(crate) fn new(max_pmtu: Maximum) -> Self {
        Self {
            upper_bound: max_pmtu.get().into(),
            attempts: MAX_PROBES_PER_SIZE,
        }
    }

    pub(crate) fn start(&mut self, max: Maximum) {
        self.upper_bound = max.get().into();
    }

    pub(crate) fn next_probe(&self, current: u64, ceiling: NonZero<u16>) -> Option<Probe> {
        let upper = self.upper_bound.min(u64::from(ceiling.get()));
        if upper <= current + SEARCH_DONE_INTERVAL {
            return None;
        }
        let size = (current + upper) / 2;
        Some(Probe(NonZero::<u16>::MIN.saturating_add(size as u16 - 1)))
    }

    pub(crate) fn probe_acked(&mut self) {
        self.attempts = MAX_PROBES_PER_SIZE;
    }

    pub(crate) fn probe_lost(&mut self, probe: Probe) {
        if let Some(left) = NonZero::new(self.attempts.get() - 1) {
            self.attempts = left;
        } else {
            self.attempts = MAX_PROBES_PER_SIZE;
            self.upper_bound = probe.get() as u64 - 1;
        }
    }
}

const _: () = assert!(MAX_PMTU <= u64::MAX - SEARCH_DONE_INTERVAL);
const _: () = assert!(mem::size_of::<Option<Probe>>() == mem::size_of::<u16>());
const _: () = assert!(mem::size_of::<Maximum>() == mem::size_of::<u16>());
const _: () = assert!(mem::size_of::<Option<Maximum>>() == mem::size_of::<u16>());
const _: () = assert!(mem::size_of::<Pmtud>() <= 16);
