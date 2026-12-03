use crate::conn::output::delivery;
use std::mem;

use crate::conn::output::control::{self, journal::storage::changes};
use crate::conn::wire::path;
use crate::wire::stream::Initiator;

const HANDSHAKE_DONE: u8 = 1 << 0;
const NEW_CONNECTION_IDS: u8 = 1 << 1;

/// Durable owner-local work that survives bounded-control backpressure.
#[derive(Default)]
#[repr(transparent)]
pub(in crate::conn) struct Derived(u8);

impl Derived {
    pub(super) fn is_pending(&self) -> bool {
        self.0 != 0
    }

    pub(super) fn is_sendable(&self, path: &path::State, control: &control::Pending) -> bool {
        let room = control.storage.available();
        self.0 & HANDSHAKE_DONE != 0 && room.raw() != 0
            || self.0 & NEW_CONNECTION_IDS != 0
                && changes::admission(control, &path.local).is_some_and(|needed| needed <= room)
    }

    pub(in crate::conn) fn establish(&mut self, local: Initiator) {
        if matches!(local, Initiator::Server) {
            self.0 |= HANDSHAKE_DONE;
        }
    }

    pub(in crate::conn) fn advertise(&mut self) {
        self.0 |= NEW_CONNECTION_IDS;
    }

    pub(super) fn reconcile(
        &mut self,
        path: &mut path::State,
        control: &mut control::Pending,
    ) -> Result<(), control::Admission> {
        if self.0 == 0 {
            return Ok(());
        }
        if self.0 & HANDSHAKE_DONE != 0 {
            control
                .storage
                .try_insert::<()>(delivery::Control::HandshakeDone)?;
            self.0 &= !HANDSHAKE_DONE;
        }
        if self.0 & NEW_CONNECTION_IDS != 0 {
            changes::queue_cids(control, &mut path.local)?;
            self.0 &= !NEW_CONNECTION_IDS;
        }
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Derived>() == 1);
    assert!(!mem::needs_drop::<Derived>());
};
