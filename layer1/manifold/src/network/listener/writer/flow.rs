use crate::network::conn::egress;
use crate::network::conn::slot::transmit::direct::Status;
use crate::network::conn::slot::transmit::outcome;
use crate::network::wire;
use crate::network::wire::send;
use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use send::reclaim::Proof as _;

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

    pub(super) fn retry(self) -> Self {
        match self {
            Self::Stalled => Self::Plain,
            other => other,
        }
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
    if sending.is_inflight() {
        return Flow::Inflight;
    }
    match send.motion() {
        Motion::Done => Flow::Done,
        Motion::Consumed => Flow::Plain,
        Motion::Ready if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT => Flow::Plain,
        Motion::Waiting | Motion::Ready => match sending.retention() {
            outcome::Retention::Held => Flow::Plain,
            outcome::Retention::Clear => Flow::Stalled,
        },
        Motion::Empty if pending == egress::Pending::Absent && sending.is_closing() => {
            Flow::Deferred
        }
        Motion::Empty if sending.retention() == outcome::Retention::Held => Flow::Held,
        Motion::Empty if pending == egress::Pending::Present => Flow::Deferred,
        Motion::Empty => Flow::Clear,
    }
}
