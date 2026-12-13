use crate::network::conn::egress;
use crate::network::conn::setup::Native;
use crate::network::conn::slot::transmit::direct::Status;
use crate::network::conn::slot::transmit::outcome;
use crate::network::wire;
use crate::network::wire::send;
use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use send::reclaim::Proof as _;

use crate::network::listener::writer::state::{self, Motion, State};

#[derive(Clone, Copy, PartialEq, Eq)]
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

pub(in crate::network::listener) fn current<'w, 'd: 'w, ID, W, B, K, const OPEN: bool>(
    sending: &Status<'_, 'w, 'd, ID, W, OPEN, impl Native<'d>>,
    send: &state::Send<'d, ID, B, K>,
    pending: egress::Pending,
) -> Flow
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    B: data::Payload<'d>,
    K: Copy,
{
    classify(sending, &send.state, pending)
}

pub(in crate::network::listener) fn classify<'w, 'd: 'w, ID, W, B, K, const OPEN: bool>(
    sending: &Status<'_, 'w, 'd, ID, W, OPEN, impl Native<'d>>,
    state: &State<'d, ID, B, K>,
    pending: egress::Pending,
) -> Flow
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
{
    if sending.is_inflight() {
        return Flow::Inflight;
    }
    match state {
        State::Idle | State::Failed(_) => idle(sending, pending),
        State::Direct(direct) => match &direct.progress {
            Err(_) => Flow::Held,
            Ok(active) if active.sent.is_empty() => Flow::Done,
            Ok(active) => match active.motion {
                Motion::Consumed => Flow::Plain,
                Motion::Ready if W::SendStorage::<'w>::RETAINS_DIRECT_INPUT => Flow::Plain,
                Motion::Waiting | Motion::Ready => match sending.retention() {
                    outcome::Retention::Held => Flow::Plain,
                    outcome::Retention::Clear => Flow::Stalled,
                },
            },
        },
    }
}

pub(in crate::network::listener) fn idle<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w,
    const OPEN: bool,
>(
    sending: &Status<'_, 'w, 'd, ID, W, OPEN, impl Native<'d>>,
    pending: egress::Pending,
) -> Flow {
    if pending == egress::Pending::Absent && sending.is_closing() {
        Flow::Deferred
    } else if sending.retention() == outcome::Retention::Held {
        Flow::Held
    } else if pending == egress::Pending::Present {
        Flow::Deferred
    } else {
        Flow::Clear
    }
}
