use crate::network::conn::egress::storage::Lease;
use o3::{buffer::storage, mem};
use std::mem::size_of;

use crate::network::conn::{Source, setup::Native};
use dope_core::{
    driver::route::Identity,
    io::{transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::buffer::resident;

use crate::network::listener::{self, conn, handler::Disposition, writer::memory};

pub(in crate::network::listener) struct Send<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) descriptor: Option<Lease<'d, { listener::IOV_CAP }>>,
    pub(in crate::network::listener) home: mem::raw::Storage<memory::raw::DirectSlot<'d, B, K>>,
    pub(super) state: State,
}

pub(super) enum State {
    Idle,
    Sent { body: bool },
    Direct(memory::raw::Direct),
    Failed(conn::Transmit),
}

pub(super) struct Active {
    pub(super) motion: Motion,
    pub(super) sent: progress::State,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Motion {
    Ready,
    Waiting,
    Consumed,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Default for Send<'d, B, K> {
    fn default() -> Self {
        Self::new(None)
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Send<'d, B, K> {
    pub(in crate::network::listener) fn new(
        home: Option<memory::raw::DirectSlot<'d, B, K>>,
    ) -> Self {
        Self {
            descriptor: None,
            home: match home {
                Some(home) => mem::raw::Storage::filled(home, ()),
                None => mem::raw::Storage::new(()),
            },
            state: State::Idle,
        }
    }

    pub(in crate::network::listener) fn error(&self) -> Option<conn::Transmit> {
        match &self.state {
            State::Idle | State::Sent { .. } => None,
            State::Direct(state) => state.progress.as_ref().err().copied(),
            State::Failed(error) => Some(*error),
        }
    }

    pub(in crate::network::listener) fn retire<'a, ID: Identity>(
        &mut self,
        failure: Option<conn::Transmit>,
        arena: &'a mut listener::raw::Arena<'d, ID, B, K, impl Native<'d>>,
    ) -> (Disposition, Option<listener::Body<'a, B, K>>) {
        let error = self.error().or(failure);
        let release =
            memory::raw::DirectSlot::release::<_, false>(self, arena, Disposition::Closed);
        if let Some(error) = error {
            self.state = State::Failed(error);
        }
        release
    }

    pub(in crate::network::listener::writer) const fn source(&self) -> Source {
        match self.state {
            State::Idle => Source::Queued,
            State::Sent { .. } | State::Direct(_) | State::Failed(..) => Source::Direct,
        }
    }
}

const _: () = assert!(
    size_of::<Send<'static, storage::Shared<resident::State<'static>>, ()>>()
        == 4 * size_of::<usize>() + size_of::<Option<Lease<'static, { listener::IOV_CAP }>>>()
);

pub(super) fn extend(
    sent: &progress::State,
    amount: transfer::Len,
) -> Result<progress::State, conn::Transmit> {
    sent.try_extend(amount)
        .map_err(|cause| exceeded(sent, cause))
}

fn exceeded(sent: &progress::State, cause: progress::Exceeded) -> conn::Transmit {
    conn::Transmit::Payload {
        offset: sent.len(),
        length: cause.requested(),
        remaining: cause.available(),
    }
}

const _: () = assert!(size_of::<Motion>() == size_of::<u8>());
