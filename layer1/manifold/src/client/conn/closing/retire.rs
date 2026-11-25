use std::marker;

use dope_core::driver::route::Identity;

use crate::client::{close, conn::{self, ClosePhase, closing::Packed}};

#[must_use = "retirement must reach an exact close outcome"]
pub struct Retire<'a, 'd, ID: Identity> {
    state: &'a mut Packed,
    pub(in crate::client) transmit: &'a mut Option<conn::Transmit>,
    pub(in crate::client) pending: &'a mut bool,
    brand: marker::PhantomData<fn(conn::Id<'d, ID>) -> conn::Id<'d, ID>>,
}

impl<'a, 'd, ID: Identity> Retire<'a, 'd, ID> {
    pub(in crate::client::conn) fn new(
        state: &'a mut Packed,
        transmit: &'a mut Option<conn::Transmit>,
        pending: &'a mut bool,
    ) -> Self {
        Self { state, transmit, pending, brand: marker::PhantomData }
    }

    pub fn transmit(&self) -> Option<&conn::Transmit> {
        self.transmit.as_ref()
    }

    pub(in crate::client) fn enter(self, reason: close::Reason) -> Stage<'a, 'd, ID> {
        let state = self.state;
        match state.phase {
            ClosePhase::Settled => return Stage::Settled(Settled::new(state)),
            ClosePhase::Retiring => return Stage::Retiring(Retiring::new(state)),
            ClosePhase::Quarantining => {}
            // The sole constructor follows claim_final's InProgress arm.
            _ => *state = state
                .merged(close::Directive::reconnect(reason))
                .with_phase(ClosePhase::Quarantining),
        }
        Stage::Started(Starting { state, brand: marker::PhantomData })
    }
}

pub(in crate::client) enum Stage<'a, 'd, ID: Identity> {
    Started(Starting<'a, 'd, ID>),
    Retiring(Retiring<'a, 'd, ID>),
    Settled(Settled<'a, 'd, ID>),
}

pub(in crate::client) struct Starting<'a, 'd, ID: Identity> {
    state: &'a mut Packed,
    brand: marker::PhantomData<fn(conn::Id<'d, ID>) -> conn::Id<'d, ID>>,
}

impl<'a, 'd, ID: Identity> Starting<'a, 'd, ID> {
    pub(in crate::client) fn reason(&self) -> close::Reason {
        self.state.rule.reason()
    }

    pub(in crate::client) fn quarantined(self) -> Retiring<'a, 'd, ID> {
        *self.state = self.state.with_phase(ClosePhase::Retiring);
        Retiring::new(self.state)
    }
}

#[repr(transparent)]
pub(in crate::client) struct Retiring<'a, 'd, ID: Identity> {
    state: &'a mut Packed,
    brand: marker::PhantomData<fn(conn::Id<'d, ID>) -> conn::Id<'d, ID>>,
}

impl<'a, 'd, ID: Identity> Retiring<'a, 'd, ID> {
    fn new(state: &'a mut Packed) -> Self {
        Self { state, brand: marker::PhantomData }
    }

    pub(in crate::client) fn reborrow(&mut self) -> conn::CloseRequest<'_, 'd, ID> {
        conn::CloseRequest {
            target: conn::CloseTarget::Retiring(&mut *self.state),
            brand: marker::PhantomData,
        }
    }

    pub(in crate::client) fn reason(&self) -> close::Reason {
        self.state.effective().reason()
    }

    pub(in crate::client) fn settle(self) -> Settled<'a, 'd, ID> {
        *self.state = self.state.with_phase(ClosePhase::Settled);
        Settled::new(self.state)
    }
}

#[repr(transparent)]
pub(in crate::client) struct Settled<'a, 'd, ID: Identity> {
    state: &'a Packed,
    brand: marker::PhantomData<fn(conn::Id<'d, ID>) -> conn::Id<'d, ID>>,
}

impl<'a, 'd, ID: Identity> Settled<'a, 'd, ID> {
    fn new(state: &'a Packed) -> Self {
        Self { state, brand: marker::PhantomData }
    }

    pub(in crate::client) fn reason(&self) -> close::Reason {
        self.state.effective().reason()
    }
}
