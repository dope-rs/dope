use std::{net::SocketAddr, ops::ControlFlow, pin::Pin};

use dope::{
    core::driver::route,
    manifold::network::datagram::{packet, send},
};
use o3::{alloc, buffer::resident::Shared, depot::capacity};

use crate::{
    conn::id,
    runtime::{
        endpoint::Udp,
        mux::handler::{self, hook::wire::udp},
    },
    stream,
};

pub(super) enum Phase<'d, const ID: u8> {
    Idle,
    Reply {
        source: SocketAddr,
        data: Vec<u8>,
        blocked: bool,
    },
    Sending(send::Owner<'d, route::KeyTag<ID>>),
    Stopped,
}

pub struct State<'d, const ID: u8> {
    pub(super) backlog: packet::Backlog<'d>,
    pub(super) phase: Phase<'d, ID>,
    pub(super) next: bool,
}

impl<'d, const ID: u8> State<'d, ID> {
    pub(in crate::runtime) fn try_new(capacity: capacity::Count) -> Result<Self, alloc::Error> {
        Ok(Self {
            backlog: packet::Backlog::try_new(capacity)?,
            phase: Phase::Idle,
            next: true,
        })
    }

    pub(in crate::runtime) fn runnable(&self) -> bool {
        match self.phase {
            Phase::Idle => !self.backlog.is_empty(),
            Phase::Reply { blocked, .. } => !blocked,
            Phase::Sending(_) | Phase::Stopped => false,
        }
    }

    pub(in crate::runtime) fn clear(&mut self) {
        self.phase = Phase::Stopped;
        self.backlog.clear();
    }

    pub(super) fn transferred(&mut self, transfer: send::Transfer<'d, route::KeyTag<ID>>) {
        match &mut self.phase {
            Phase::Sending(owner) if *owner == send::Owner::Queued(transfer.queued()) => {
                *owner = send::Owner::Flight(transfer.flight());
            }
            Phase::Reply { blocked, .. } => *blocked = false,
            _ => {}
        }
    }

    pub(super) fn settled<Q>(
        &mut self,
        done: &send::Settlement<'_, 'd, route::KeyTag<ID>, Q>,
    ) -> bool {
        match &mut self.phase {
            Phase::Sending(owner) if *owner == done.owner() => {
                let failed = !matches!(done.outcome(), send::Outcome::Sent(_));
                self.phase = if failed { Phase::Stopped } else { Phase::Idle };
                failed
            }
            Phase::Reply { blocked, .. } => {
                *blocked = false;
                false
            }
            _ => false,
        }
    }

    pub(super) fn intercept<'turn, H, B>(
        &mut self,
        source: SocketAddr,
        packet: packet::Packet<'turn, 'd>,
        handler: Pin<&mut H>,
    ) -> ControlFlow<(), packet::Packet<'turn, 'd>>
    where
        H: handler::Handler<ID, B, Shared<'d>, id::Driver<'d>>,
        B: stream::Recv,
    {
        if matches!(self.phase, Phase::Stopped) {
            return ControlFlow::Break(());
        }
        if !matches!(self.phase, Phase::Idle) || !self.backlog.is_empty() {
            drop(self.backlog.try_push(source, packet));
            return ControlFlow::Break(());
        }
        Self::classify(&mut self.phase, source, packet, handler)
    }

    pub(super) fn classify<'turn, H, B>(
        phase: &mut Phase<'d, ID>,
        source: SocketAddr,
        packet: packet::Packet<'turn, 'd>,
        handler: Pin<&mut H>,
    ) -> ControlFlow<(), packet::Packet<'turn, 'd>>
    where
        H: handler::Handler<ID, B, Shared<'d>, id::Driver<'d>>,
        B: stream::Recv,
    {
        match <Udp<'d, H, ID, B> as udp::Mode<H, ID, B, Shared<'d>, id::Driver<'d>>>::call(
            handler,
            source,
            packet.as_ref(),
        ) {
            ControlFlow::Continue(()) => ControlFlow::Continue(packet),
            ControlFlow::Break(reply) => {
                if let Some(data) = reply {
                    *phase = Phase::Reply {
                        source,
                        data,
                        blocked: false,
                    };
                }
                ControlFlow::Break(())
            }
        }
    }
}
