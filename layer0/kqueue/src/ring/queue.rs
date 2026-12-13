use crate::reactor::ready::Poll as _;
use dope_sys::{
    Errno,
    engine::{self, admit},
    io::reactor::{
        Full,
        complete::{self, Queue as _, Vacancy as _},
        ready::{Cause, Fault},
    },
    memory::buffer,
};
use o3::depot::capacity::Limit;
use std::task;

use crate::{
    reactor::{State, watch::Poll},
    ring::{Done, Ring, Slot, control, event::Event, sealed::slots::Slots},
    store::done,
};

pub struct Vacancy<'a, T: complete::Token, L: buffer::Receive> {
    pub(crate) state: &'a mut State<T, L>,
    pub(crate) vacant: done::Vacancy<'a, Event<T>>,
}

impl<'a, T: complete::Token, L: buffer::Receive> Vacancy<'a, T, L> {
    pub(super) fn try_new(ring: &'a mut Ring<T, L>) -> Option<Self> {
        const {
            assert!(size_of::<Self>() == 2 * size_of::<usize>());
        }
        Some(Self {
            state: &mut ring.state,
            vacant: ring.pending.vacant()?,
        })
    }
}

pub struct Chain<'a, T: complete::Token, L: buffer::Receive, const N: usize> {
    pub(super) state: &'a mut State<T, L>,
    pub(super) pending: done::Batch<'a, Event<T>, N>,
}

impl<'a, T: complete::Token, L: buffer::Receive> engine::Queue<'a, T> for &'a mut Ring<T, L> {
    type Slot = Slot;
    type Reject = Fault;
    type Vacancy = Vacancy<'a, T, L>;
    type Chain<const N: usize> = Chain<'a, T, L, N>;
    type Entry = control::Entry<T>;
    type Retirement = engine::Retirement;

    fn try_retire(
        self,
        slot: Slot,
        _: Self::Entry,
    ) -> Result<task::Poll<Self::Retirement>, admit::Error<Fault>> {
        control::retire(self, slot)
            .map(|state| state.map(engine::Retirement::Closed))
            .map_err(admit::Error::Rejected)
    }

    fn is_empty(&self) -> bool {
        !self.state.has_changes()
    }

    fn try_one(self) -> Result<Self::Vacancy, admit::Error<Fault>> {
        self.state.poll.check().map_err(admit::Error::Rejected)?;
        Vacancy::try_new(self).ok_or(Full.into())
    }

    fn try_reserve<const N: usize>(
        self,
        limit: Limit<N>,
    ) -> Result<Self::Chain<N>, admit::Error<Fault>> {
        let Ring { state, pending } = self;
        state.poll.check().map_err(admit::Error::Rejected)?;
        Ok(Chain {
            state,
            pending: done::Batch::try_new(pending, limit)?,
        })
    }

    fn try_push<const N: usize>(
        self,
        entries: &[Self::Entry; N],
    ) -> Result<(), admit::Error<Fault>> {
        self.state.poll.check().map_err(admit::Error::Rejected)?;
        control::submit(self, entries).map_err(Into::into)
    }
}

pub(super) fn post<T: complete::Token>(
    pending: &mut Done<T>,
    poll: &mut Poll<Slots, Fault>,
    event: Event<T>,
) {
    match pending.vacant() {
        Some(vacant) => vacant.push(event),
        None => {
            poll.fail(Cause::Changes(Errno::NO_BUFFER_SPACE).into());
        }
    }
}
