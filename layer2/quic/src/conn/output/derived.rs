use crate::conn::output::delivery;
use std::mem;

use crate::conn::output::control::{self, journal::storage::changes};
use crate::conn::wire::path::{self, setup::NewToken};
use crate::runtime::mux::router::routing::issuer;
use crate::wire::stream::Initiator;

const HANDSHAKE_DONE: u8 = 1 << 0;
const NEW_CONNECTION_IDS: u8 = 1 << 1;
const NEW_TOKEN: u8 = 1 << 2;

/// Durable owner-local work that survives bounded-control backpressure.
#[derive(Default)]
#[repr(transparent)]
pub(in crate::conn) struct Derived(u8);

impl Derived {
    pub(super) fn is_pending(&self) -> bool {
        self.0 != 0
    }

    pub(super) fn is_sendable(
        &self,
        path: &path::State,
        control: &control::State,
        valid: bool,
    ) -> bool {
        let room = control.storage.available();
        (self.0 & HANDSHAKE_DONE != 0 || self.0 & NEW_TOKEN != 0 && valid) && room.raw() != 0
            || self.0 & NEW_CONNECTION_IDS != 0
                && changes::admission(control, &path.local).is_some_and(|needed| needed <= room)
    }

    pub(in crate::conn) fn establish(&mut self, local: Initiator) {
        if matches!(local, Initiator::Server) {
            self.0 |= HANDSHAKE_DONE | NEW_TOKEN;
        }
    }

    pub(in crate::conn) fn renew_token(&mut self) {
        self.0 |= NEW_TOKEN;
    }

    pub(in crate::conn) fn advertise(&mut self) {
        self.0 |= NEW_CONNECTION_IDS;
    }

    pub(super) fn reconcile(
        &mut self,
        path: &mut path::State,
        control: &mut control::State,
        valid: bool,
        mint: &impl issuer::Mint,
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
        if self.0 & NEW_TOKEN != 0 {
            if mint.is_enabled() {
                if !valid || control.storage.available().raw() == 0 {
                    return Ok(());
                }
                control
                    .storage
                    .try_insert::<()>(delivery::Control::NewToken)?;
                *path.origin.token() = Some(NewToken::Queued);
            }
            self.0 &= !NEW_TOKEN;
        }
        Ok(())
    }
}

const _: () = {
    assert!(mem::size_of::<Derived>() == 1);
    assert!(!mem::needs_drop::<Derived>());
};
