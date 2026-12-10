use crate::network::conn::{Setup, setup::Native};
pub mod raw;

use dope_core::driver::{route::Identity, schedule::ready};
use send::Store as _;

use crate::network::conn::slot::types;
use crate::network::conn::{pool::Key, slot::transmit::outcome};
use crate::network::wire;
use crate::network::wire::send;

pub struct Status<
    'a,
    'w,
    'd,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    const OPEN: bool = false,
    N: Native<'d> = Setup<'d>,
> {
    slot: &'a types::Control<'w, 'd, ID, W, N>,
}

#[repr(transparent)]
pub(crate) struct Open<'a, 'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d> = Setup<'d>>(
    &'a mut types::Control<'w, 'd, ID, W, N>,
);

impl<'a, 'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>> Open<'a, 'w, 'd, ID, W, N> {
    pub(crate) fn try_new(slot: &'a mut types::Control<'w, 'd, ID, W, N>) -> Option<Self> {
        (!slot.send_status().is_closed()).then_some(Self(slot))
    }

    pub(crate) fn route(&self) -> (Key<'d, ID>, ready::Target<'d>) {
        (self.0.key(), self.0.io().wake_target())
    }

    pub(crate) fn status(&self) -> Status<'_, 'w, 'd, ID, W, true, N> {
        Status { slot: self.0 }
    }

    pub(crate) fn into_inner(self) -> &'a mut types::Control<'w, 'd, ID, W, N> {
        self.0
    }
}

impl<'a, 'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, N: Native<'d>>
    Status<'a, 'w, 'd, ID, W, false, N>
{
    pub(in crate::network::conn::slot) fn new(slot: &'a types::Control<'w, 'd, ID, W, N>) -> Self {
        Self { slot }
    }

    pub fn is_closed(&self) -> bool {
        self.slot.io().is_closing() || self.slot.engine.lifecycle.close.has_shutdown()
    }
}

impl<'w, 'd, ID: Identity + 'w, W: wire::Spec + 'w, const OPEN: bool, N: Native<'d>>
    Status<'_, 'w, 'd, ID, W, OPEN, N>
{
    pub fn is_inflight(&self) -> bool {
        self.slot.engine.active.get().is_some()
    }

    pub fn is_waiting(&self) -> bool {
        self.slot.engine.lifecycle.is_waiting::<W>()
    }

    pub fn retention(&self) -> outcome::Retention {
        if !self.slot.send.view().len().is_zero() {
            outcome::Retention::Held
        } else {
            outcome::Retention::Clear
        }
    }

    pub fn is_closing(&self) -> bool {
        !OPEN && self.slot.engine.lifecycle.close.is_shutting()
    }
}
