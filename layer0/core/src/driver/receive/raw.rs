use std::{num, ops::ControlFlow, ptr};

use o3::depot;

use crate::{driver::{self, receive::Index, schedule::ready}, io};

// SAFETY: receive indices are the complete zero-based u32 ready domain;
// scalar conversions are deterministic and cannot panic or reenter storage.
unsafe impl depot::raw::Compact for Index {
    const MAX: u32 = u32::MAX - 1;

    fn into_raw(self) -> u32 {
        self.0.raw()
    }

    unsafe fn from_raw(raw: u32) -> Self {
        let code = unsafe { num::NonZero::<u32>::new_unchecked(raw + 1) };
        Self(ready::DynamicIndex::from_code(code))
    }
}

impl<'d> driver::Context<'_, 'd> {
    /// Reclaims a terminal routed receive and reports its original target and outcome.
    pub fn retire<'event>(
        &mut self,
        event: o3::mem::slot::Occupied<'event, io::Event<'d>>,
    ) -> ControlFlow<o3::mem::slot::Occupied<'event, io::Event<'d>>> {
        let io::event::Kind::RetiredRecv(done) = event.as_ref() else {
            return ControlFlow::Break(event);
        };
        // SAFETY: this exclusive occupied event owns the matched payload.
        // Read it once, then disarm Event before reclamation can run.
        let done = unsafe { ptr::read(done) };
        let _vacant = event.into_uninit();
        self.reclaim(done);
        ControlFlow::Continue(())
    }
}
