use crate::network::conn::egress::storage::Lease;
use o3::buffer::storage;
use std::mem;

use crate::network::conn::{Consumed, Source, event};
use dope_core::{
    driver::{result, route::Identity},
    io::{transfer, transfer::progress},
};
use dope_net::link::egress::data;
use o3::buffer::resident;
use o3::mem::slot;

use crate::network::listener::{self, conn, handler::Disposition, writer::memory};

pub(in crate::network::listener) struct Send<'d, B: data::raw::Payload<'d>, K: Copy> {
    pub(in crate::network::listener) descriptor: Option<Lease<'d, { listener::IOV_CAP }>>,
    state: State<'d, B, K>,
}

enum State<'d, B: data::raw::Payload<'d>, K: Copy> {
    Queued,
    Fixed(memory::DirectSlot<'d, B, K>),
    Direct(memory::raw::Direct<'d, B, K>),
    Failed(conn::Transmit, Option<memory::DirectSlot<'d, B, K>>),
}

pub(super) enum Progress {
    Active(Active),
    Failed(Fault),
    Rejected(event::SendFailure<result::SubmitError>),
}

pub(super) struct Active {
    pub(super) motion: Motion,
    pub(super) sent: progress::State,
}

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Motion {
    Empty,
    Done,
    Ready,
    Waiting,
    Consumed,
}

#[derive(Clone, Copy)]
pub(super) struct Fault {
    offset: transfer::Len,
    length: transfer::Len,
    remaining: transfer::Len,
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Default for Send<'d, B, K> {
    fn default() -> Self {
        Self::new(None)
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> State<'d, B, K> {
    fn new(home: Option<memory::DirectSlot<'d, B, K>>) -> Self {
        match home {
            Some(home) => Self::Fixed(home),
            None => Self::Queued,
        }
    }
}

impl<'d, B: data::raw::Payload<'d>, K: Copy> Send<'d, B, K> {
    pub(in crate::network::listener) fn new(home: Option<memory::DirectSlot<'d, B, K>>) -> Self {
        Self {
            descriptor: None,
            state: State::new(home),
        }
    }

    pub(super) fn home(&self) -> Option<memory::DirectSlot<'d, B, K>> {
        let fixed = match &self.state {
            State::Fixed(home) | State::Failed(_, Some(home)) => home,
            State::Queued | State::Direct(_) | State::Failed(_, None) => return None,
        };
        Some(memory::DirectSlot { home: fixed.home })
    }

    pub(in crate::network::listener) fn begin(
        &mut self,
        home: memory::DirectSlot<'d, B, K>,
        total: transfer::NonZero,
        body: Option<transfer::NonZero>,
    ) {
        self.state = State::Direct(memory::raw::Direct {
            home,
            body,
            progress: Progress::Active(Active {
                sent: progress::State::new(transfer::Len::from_nonzero(total)),
                motion: Motion::Ready,
            }),
        });
    }

    pub(in crate::network::listener) fn direct(
        &mut self,
    ) -> Option<&mut memory::raw::Direct<'d, B, K>> {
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

    pub(in crate::network::listener) fn complete(
        &mut self,
        consumed: Consumed,
    ) -> Option<Disposition> {
        let State::Direct(direct) = &mut self.state else {
            return Some(Disposition::Closed);
        };
        let Progress::Active(active) = &mut direct.progress else {
            return Some(Disposition::Closed);
        };
        let amount = consumed.into_len();
        if amount == active.sent.left() {
            return Some(Disposition::Sent);
        }
        if let Err(fault) = active.extend(amount.nonzero()?) {
            direct.progress = Progress::Failed(fault);
            return Some(Disposition::Closed);
        }
        None
    }

    pub(in crate::network::listener) fn retire<'a, ID: Identity>(
        &mut self,
        failure: Option<conn::Transmit>,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Option<slot::Occupied<'a, (B, mem::MaybeUninit<K>)>> {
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
            None => State::new(home),
        };
        body
    }

    pub(in crate::network::listener) fn sent<'a, ID: Identity>(
        &mut self,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Option<slot::Occupied<'a, (B, mem::MaybeUninit<K>)>> {
        let (home, body) = self.direct()?.retire(arena);
        self.state = State::new(home);
        body
    }

    pub(in crate::network::listener) fn detach<'a, ID: Identity>(
        &mut self,
        arena: &'a mut memory::Arena<'d, ID, B, K>,
    ) -> Option<slot::Occupied<'a, (B, mem::MaybeUninit<K>)>> {
        let body = self.direct()?.retire(arena).1;
        self.state = State::Queued;
        body
    }

    pub(in crate::network::listener::writer) fn motion(&self) -> Motion {
        match &self.state {
            State::Direct(memory::raw::Direct {
                progress: Progress::Active(active),
                ..
            }) => {
                if active.sent.is_empty() {
                    Motion::Done
                } else {
                    active.motion
                }
            }
            _ => Motion::Empty,
        }
    }

    pub(in crate::network::listener::writer) const fn source(&self) -> Source {
        match self.state {
            State::Queued | State::Fixed(_) => Source::Queued,
            State::Direct(_) | State::Failed(..) => Source::Direct,
        }
    }
}

const _: () = assert!(
    mem::size_of::<Send<'static, storage::Shared<resident::State<'static>>, ()>>()
        == mem::size_of::<
            memory::raw::Direct<'static, storage::Shared<resident::State<'static>>, ()>,
        >() + mem::size_of::<Option<Lease<'static, { listener::IOV_CAP }>>>()
);

impl Progress {
    fn error(&self) -> Option<conn::Transmit> {
        match self {
            Self::Active(_) => None,
            Self::Failed(fault) => Some(fault.transmit()),
            Self::Rejected(failure) => Some(conn::Transmit::Rejected(*failure)),
        }
    }
}

impl Active {
    pub(super) fn extend(&mut self, amount: transfer::NonZero) -> Result<(), Fault> {
        self.sent = self
            .sent
            .try_extend(transfer::Len::from_nonzero(amount))
            .map_err(|cause| Fault::new(self.sent.len(), cause.requested(), cause.available()))?;
        Ok(())
    }
}

impl Fault {
    pub(super) fn new(offset: transfer::Len, length: transfer::Len, left: transfer::Len) -> Self {
        Self {
            offset,
            length,
            remaining: left,
        }
    }

    const fn transmit(self) -> conn::Transmit {
        conn::Transmit::Payload {
            offset: self.offset,
            length: self.length,
            remaining: self.remaining,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Fault>() == 3 * mem::size_of::<transfer::Len>());
    assert!(mem::size_of::<Motion>() == mem::size_of::<u8>());
};
