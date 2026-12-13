use crate::network::listener::sealed::Arena;
use crate::network::{
    conn::{Source, egress::storage::Lease, setup::Native},
    listener::{
        self, Home, conn,
        handler::Disposition,
        writer::memory::{Direct, DirectSlot},
    },
};
use dope_core::{
    driver::route::{Identity, KeyTag},
    io::{transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::{
    base::{Either, cell::region},
    buffer::{resident, storage},
    depot::arena::pool::recycle,
    mem::{self, slot},
};
use std::{mem::size_of, ops::ControlFlow};

type Partial<'d, ID, B, K> = DirectSlot<'d, ID, B, K, recycle::Staged>;
type Live<'a, T> = slot::Occupied<'a, T, (), slot::Tagged>;
type Empty<'a, T> = slot::Vacant<'a, T, (), slot::Tagged>;

pub(in crate::network::listener) struct Held<'a, 'd, ID: Identity, B, K> {
    pub(in crate::network::listener) home: Live<'a, Home<'d, ID, B, K>>,
    pub(in crate::network::listener) stage: Empty<'a, Partial<'d, ID, B, K>>,
}

pub(in crate::network::listener) struct Staged<'a, 'd, ID: Identity, B, K> {
    pub(in crate::network::listener) home: Empty<'a, Home<'d, ID, B, K>>,
    pub(in crate::network::listener) stage: Live<'a, Partial<'d, ID, B, K>>,
}

type Entry<'a, T> = ControlFlow<Live<'a, T>, Empty<'a, T>>;
type Slots<'a, 'd, ID, B, K> = (
    Entry<'a, Home<'d, ID, B, K>>,
    Empty<'a, Partial<'d, ID, B, K>>,
);

pub(in crate::network::listener) struct Homes<'d, ID: Identity, B, K> {
    pub(in crate::network::listener) home: Option<Home<'d, ID, B, K>>,
    staged: Option<Partial<'d, ID, B, K>>,
}

impl<'d, ID: Identity, B, K> Homes<'d, ID, B, K> {
    pub(in crate::network::listener) fn slots(
        &mut self,
        arena: &recycle::Storage<'d, listener::Path<ID>, listener::Frame, (B, K)>,
    ) -> Slots<'_, 'd, ID, B, K> {
        let stage = match mem::raw::Storage::select(&mut self.staged) {
            ControlFlow::Break(live) => {
                let (partial, empty) = live.take();
                self.home = Some(Either::Right(partial.0.clear(arena)));
                empty
            }
            ControlFlow::Continue(empty) => empty,
        };
        (mem::raw::Storage::select(&mut self.home), stage)
    }
}

pub(in crate::network::listener) struct Send<'d, ID: Identity, B, K> {
    pub(in crate::network::listener) descriptor: Option<Lease<'d, ID, { listener::IOV_CAP }>>,
    pub(in crate::network::listener) homes: Homes<'d, ID, B, K>,
    pub(in crate::network::listener) state: State<'d, ID, B, K>,
}

pub(in crate::network::listener) enum State<'d, ID: Identity, B, K> {
    Idle,
    Direct(Direct<'d, ID, B, K>),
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

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy> Default for Send<'d, ID, B, K> {
    fn default() -> Self {
        Self::new(None)
    }
}

impl<'d, ID: Identity, B: data::Payload<'d>, K: Copy> Send<'d, ID, B, K> {
    pub(in crate::network::listener) fn new(home: Option<Home<'d, ID, B, K>>) -> Self {
        Self {
            descriptor: None,
            homes: Homes { home, staged: None },
            state: State::Idle,
        }
    }

    pub(in crate::network::listener) fn error(&self) -> Option<conn::Transmit> {
        match &self.state {
            State::Idle => None,
            State::Direct(state) => state.progress.as_ref().err().copied(),
            State::Failed(error) => Some(*error),
        }
    }

    pub(in crate::network::listener) fn retire<'a>(
        &mut self,
        failure: Option<conn::Transmit>,
        arena: &'a mut Arena<'d, ID, B, K, impl Native<'d>>,
        token: &mut region::Token<region::Identity<'d, 1>>,
    ) -> (Disposition, Option<listener::Body<'a, B, K>>) {
        let error = self.error().or(failure);
        let release = DirectSlot::release(self, arena, Disposition::Closed, token);
        if let Some(error) = error {
            self.state = State::Failed(error);
        }
        release
    }

    pub(super) const fn source(&self) -> Source {
        match self.state {
            State::Idle => Source::Queued,
            State::Direct(_) | State::Failed(..) => Source::Direct,
        }
    }
}

const _: () = {
    type Body<'d> = storage::Shared<resident::State<'d>>;
    assert!(
        size_of::<Send<'_, KeyTag<1>, Body<'_>, ()>>()
            == (if cfg!(target_os = "macos") { 9 } else { 7 }) * size_of::<usize>()
                + size_of::<Option<Lease<'_, KeyTag<1>, { listener::IOV_CAP }>>>()
    );
    assert!(size_of::<Option<DirectSlot<'_, KeyTag<1>, Body<'_>, ()>>>() == size_of::<usize>());
    assert!(size_of::<Motion>() == size_of::<u8>());
};

pub(super) fn extend(
    sent: &progress::State,
    amount: transfer::Len,
) -> Result<progress::State, conn::Transmit> {
    sent.try_extend(amount)
        .map_err(|cause| exceeded(sent, cause))
}

pub(super) fn exceeded(sent: &progress::State, cause: progress::Exceeded) -> conn::Transmit {
    conn::Transmit::Payload {
        offset: sent.len(),
        length: cause.requested(),
        remaining: cause.available(),
    }
}
