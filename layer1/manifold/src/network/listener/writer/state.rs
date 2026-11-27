use std::{mem::{self, MaybeUninit}, ptr::NonNull};

use dope_core::driver::route::Identity;
use dope_net::link::egress::data;
use crate::network::connection::Consumed;
use memory::access;
use o3::{buffer::resident, mem::slot};

use crate::network::listener::{conn, handler::Disposition, writer::memory};

pub(in crate::network::listener) struct Send<'d, B: data::raw::Payload<'d>, K: Copy> {
    state: State<'d, B, K>,
}

enum State<'d, B: data::raw::Payload<'d>, K: Copy> {
    Queued,
    Fixed(NonNull<memory::raw::Home<memory::Frame<'d, B, K>>>),
    Direct(access::Direct<'d, B, K>),
    Failed(conn::Transmit, Option<NonNull<memory::raw::Home<memory::Frame<'d, B, K>>>>),
}

#[repr(u8)]
pub(in crate::network::listener::writer) enum Mode {
    Queued,
    Direct,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Send<'d, B, K> {
    pub(in crate::network::listener) fn new(
        home: Option<NonNull<memory::raw::Home<memory::Frame<'d, B, K>>>>,
    ) -> Self {
        Self {
            state: match home {
                Some(home) => State::Fixed(home),
                None => State::Queued,
            },
        }
    }

    pub(in crate::network::listener) fn home(
        &self,
    ) -> Option<NonNull<memory::raw::Home<memory::Frame<'d, B, K>>>> {
        match self.state {
            State::Fixed(home) => Some(home),
            State::Failed(_, home) => home,
            State::Queued | State::Direct(_) => None,
        }
    }

    pub(in crate::network::listener) fn begin(
        &mut self,
        direct: access::Direct<'d, B, K>,
    ) {
        self.state = State::Direct(direct);
    }

    pub(in crate::network::listener::writer) fn direct(
        &mut self,
    ) -> Option<&mut access::Direct<'d, B, K>> {
        match &mut self.state {
            State::Direct(direct) => Some(direct),
            State::Queued | State::Fixed(_) | State::Failed(..) => None,
        }
    }

    pub(in crate::network::listener) fn error(&self) -> Option<conn::Transmit> {
        match &self.state {
            State::Queued | State::Fixed(_) => None,
            State::Direct(state) => state.progress.error(),
            State::Failed(error, _) => Some(*error),
        }
    }

    pub(in crate::network::listener::writer) fn complete(
        &mut self,
        consumed: Consumed,
    ) -> Option<Disposition> {
        match self.direct() {
            Some(direct) => direct.progress.complete(consumed),
            None => Some(Disposition::Closed),
        }
    }

    pub(in crate::network::listener) fn retire<'a, ID: Identity>(
        &mut self,
        failure: Option<conn::Transmit>,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Option<slot::Occupied<'a, (B, MaybeUninit<K>)>> {
        let direct = match &mut self.state {
            State::Direct(direct) => direct,
            State::Failed(..) => return None,
            State::Queued | State::Fixed(_) => {
                self.state = State::Failed(failure?, self.home());
                return None;
            }
        };
        let error = direct.progress.error().or(failure);
        let (home, body) = direct.retire(arena);
        self.state = match error {
            Some(error) => State::Failed(error, home),
            None => Self::new(home).state,
        };
        body
    }

    pub(in crate::network::listener::writer) fn sent<'a, ID: Identity>(
        &mut self,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Option<slot::Occupied<'a, (B, MaybeUninit<K>)>> {
        let (home, body) = self.direct()?.retire(arena);
        *self = Self::new(home);
        body
    }

    pub(in crate::network::listener) fn detach<'a, ID: Identity>(
        &mut self,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Option<slot::Occupied<'a, (B, MaybeUninit<K>)>> {
        let body = self.direct()?.retire(arena).1;
        self.state = State::Queued;
        body
    }

    pub(in crate::network::listener::writer) fn motion(&self) -> access::Motion {
        match &self.state {
            State::Queued | State::Fixed(_) | State::Failed(..) => access::Motion::Empty,
            State::Direct(state) => state.progress.motion(),
        }
    }

    pub(in crate::network::listener::writer) const fn mode(&self) -> Mode {
        match self.state {
            State::Queued | State::Fixed(_) => Mode::Queued,
            State::Direct(_) | State::Failed(..) => Mode::Direct,
        }
    }
}

const _: () = assert!(
    mem::size_of::<Send<'static, resident::Shared<'static>, ()>>()
        == mem::size_of::<access::Direct<'static, resident::Shared<'static>, ()>>()
);
const _: () = {
    assert!(mem::size_of::<Mode>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Mode>() == mem::align_of::<bool>());
};
