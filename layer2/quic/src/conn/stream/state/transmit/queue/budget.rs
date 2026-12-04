use o3::base::num::bounded;

use crate::stream::outbound;

use crate::conn::stream::event::queue;
use crate::conn::{self, life::options};
use crate::stream;
use std::{mem, num};

pub(in crate::conn::stream) enum Denied {
    Blocked,
    TooLarge,
}

struct Limit {
    wire: num::NonZero<usize>,
    resident: num::NonZero<usize>,
    parts: options::Parts,
}

/// Connection-wide ownership accounting and edge-triggered retry wakeup.
pub(in crate::conn::stream) struct Budget {
    pub(super) used: stream::Charge,
    limit: Limit,
    wake: bounded::raw::U32<0, 1>,
}

impl Budget {
    pub(super) const fn new(
        wire: num::NonZero<usize>,
        resident: num::NonZero<usize>,
        parts: options::Parts,
    ) -> Self {
        Self {
            used: stream::Charge {
                wire_bytes: 0,
                resident_bytes: 0,
                segments: 0,
            },
            limit: Limit {
                wire,
                resident,
                parts,
            },
            wake: bounded::raw::U32::exact::<0>(),
        }
    }

    fn fits_limit(&self, charge: stream::Charge) -> bool {
        charge.wire_bytes <= self.limit.wire.get()
            && charge.resident_bytes <= self.limit.resident.get()
            && charge.segments <= self.limit.parts.get()
    }

    pub(super) fn admit(&mut self, charge: stream::Charge) -> Result<(), Denied> {
        match self.check(charge) {
            Err(Denied::Blocked) => {
                self.block();
                Err(Denied::Blocked)
            }
            result => result,
        }
    }

    pub(in crate::conn::stream) fn block(&mut self) {
        self.wake = bounded::raw::U32::exact::<1>();
    }

    pub(in crate::conn::stream) fn check(&self, charge: stream::Charge) -> Result<(), Denied> {
        if !self.fits_limit(charge) {
            return Err(Denied::TooLarge);
        }
        if charge.wire_bytes > self.limit.wire.get() - self.used.wire_bytes
            || charge.resident_bytes > self.limit.resident.get() - self.used.resident_bytes
            || charge.segments > self.limit.parts.get() - self.used.segments
        {
            return Err(Denied::Blocked);
        }
        Ok(())
    }

    /// The queue retains this exact budget unchanged between admission and publication.
    pub(in crate::conn::stream) fn commit(
        &mut self,
        charge: stream::Charge,
        buffers: &mut outbound::BufferCache,
    ) {
        self.used.wire_bytes += charge.wire_bytes;
        self.used.resident_bytes += charge.resident_bytes;
        self.used.segments += charge.segments;
        self.trim(buffers);
    }

    /// The returned prefix retains the same queue whose admission charged these bytes.
    pub(in crate::conn::stream::state::transmit) fn release<const TRACKED: usize>(
        &mut self,
        released: stream::Charge,
        events: &mut queue::Pending,
        effects: &mut conn::Effects<TRACKED>,
    ) {
        self.used.wire_bytes -= released.wire_bytes;
        self.used.resident_bytes -= released.resident_bytes;
        self.used.segments -= released.segments;
        if self.wake.get() != 0 && released != stream::Charge::default() {
            self.wake = bounded::raw::U32::exact::<0>();
            events.set_writable();
            effects.insert(conn::Effects::NOTIFY);
        }
    }

    /// Every balance is admitted below this limit; release only decreases it.
    fn trim(&mut self, buffers: &mut outbound::BufferCache) {
        buffers.trim_to(self.limit.resident.get() - self.used.resident_bytes);
    }
}

const _: () = assert!(mem::size_of::<Budget>() == 7 * mem::size_of::<usize>());
