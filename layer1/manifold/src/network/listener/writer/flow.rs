use crate::network::conn::egress;
use crate::network::conn::slot::transmit::direct::Status;
use crate::network::conn::slot::transmit::outcome;
use crate::network::wire;
use crate::network::wire::send;
use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use send::reclaim::Policy as _;

use crate::network::listener::writer::{memory::direct::Motion, state};

#[derive(Clone, Copy)]
pub(in crate::network::listener) enum Flow {
    Clear,
    Done,
    Inflight,
    Plain,
    Stalled,
    Held,
    Deferred,
}

impl Flow {
    pub(super) fn is_runnable(self, waiting: bool) -> bool {
        match self {
            Self::Done => true,
            Self::Plain | Self::Deferred => !waiting,
            _ => false,
        }
    }

    pub(in crate::network::listener) fn observe<
        'w,
        'd: 'w,
        ID: Identity + 'w,
        W: wire::Spec + 'w,
    >(
        self,
        sending: &Status<'_, 'w, 'd, ID, W>,
    ) -> Self {
        match self {
            Self::Clear | Self::Deferred if sending.retention() == outcome::Retention::Held => {
                Self::Held
            }
            Self::Stalled if sending.retention() == outcome::Retention::Held => Self::Plain,
            other => other,
        }
    }

    pub(super) fn retry(self) -> Self {
        match self {
            Self::Stalled => Self::Plain,
            other => other,
        }
    }
}

pub(in crate::network::listener) fn unheld<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
>(
    sending: &Status<'_, 'w, 'd, ID, W>,
    send: &state::Send<'d, B, K>,
    pending: egress::Pending,
) -> Flow {
    if sending.is_inflight() {
        return Flow::Inflight;
    }
    match send.motion() {
        Motion::Empty => {}
        Motion::Done => return Flow::Done,
        Motion::Consumed => return Flow::Plain,
        Motion::Waiting => return Flow::Stalled,
        Motion::Ready if W::Reclaim::RETAINS_DIRECT_INPUT => {
            return Flow::Plain;
        }
        Motion::Ready => return Flow::Stalled,
    }
    if matches!(pending, egress::Pending::Present) || sending.is_closing() {
        Flow::Deferred
    } else {
        Flow::Clear
    }
}

pub(in crate::network::listener) fn current<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
>(
    sending: &Status<'_, 'w, 'd, ID, W>,
    send: &state::Send<'d, B, K>,
    pending: egress::Pending,
) -> Flow {
    unheld(sending, send, pending).observe(sending)
}
