use std::mem;

use dope_core::{
    driver::{
        route::Identity,
        schedule::{clock, ready},
    },
    io::socket,
};
use o3::base::time::Positive;

use crate::{
    client::{conn::engine::liveness, deadline},
    network::{conn::slot::types, wire},
};

#[derive(Clone, Copy)]
pub(in crate::client) enum Deadline {
    None,
    Ensure,
    Progress,
    Cancel,
}

impl Deadline {
    pub(in crate::client::conn::engine) fn apply<'w, 'd: 'w, ID: Identity + 'w, W, P, X>(
        self,
        state: &mut liveness::State<'d, ID, P, X>,
        source: &types::Control<'w, 'd, ID, W>,
        target: ready::Target<'d>,
        now: clock::Moment<'d>,
        window: Positive,
    ) where
        W: wire::Spec + 'w + 'd,
        P: socket::Prepared,
        X: liveness::Schedule<'d, ID, P>,
    {
        match self {
            Self::None => {}
            Self::Ensure => state.ensure_after(source, target, deadline::Fixed::Send, now, window),
            Self::Progress => state.arm_after(source, target, deadline::Fixed::Send, now, window),
            Self::Cancel => state.cancel(source, target, deadline::Kind::Send),
        }
    }
}

const _: () = assert!(mem::size_of::<Deadline>() == 1);
