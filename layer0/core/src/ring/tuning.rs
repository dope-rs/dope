use std::{cell::Cell, mem, num, ops::ControlFlow, task::Poll};

use crate::{
    Backend, Errno,
    ring::{Terminal, Violation},
};
use dope_sys::{
    engine::{self, Port, Queue, admit},
    io::{
        reactor::{
            event::{Connect, fault},
            submit::{Control, Target as _},
        },
        socket,
    },
    memory::buffer,
    ring::cqe::outcome::Outcome,
    table::{
        reclaim::Kind,
        token::{self, Close as _, Codec, Tuning as _, host},
    },
};
use o3::{alloc, base::num::bounded, depot::queue::indexed::fifo::forward};

pub(crate) fn errno(error: Connect) -> Errno {
    match error {
        Connect::Option(errno) | Connect::Connect(errno) => errno,
    }
}

type Slot = <Backend as engine::raw::Native>::Slot;

pub(super) fn target<T: Codec>(slot: Slot) -> T::Tuning {
    from_index::<T>(slot.index())
}

fn from_index<T: Codec>(index: u32) -> T::Tuning {
    let index: <T::Context as token::Context>::Slot =
        bounded::raw::U32::clamp(index as usize).into();
    T::Tuning::new(index)
}

type State<E, const N: usize> = forward::Row<Record<E>, Values<N>>;

#[derive(Debug)]
pub struct Values<const N: usize>([Cell<std::ffi::c_int>; N]);

impl<const N: usize> Default for Values<N> {
    fn default() -> Self {
        Self([const { Cell::new(0) }; N])
    }
}

#[derive(Debug)]
pub struct Record<E: Copy> {
    target: Option<E>,
    status: Status,
    connect: Option<socket::Deferred<Slot>>,
}

/// Progress and cancellation of the current option flight.
#[derive(Debug)]
struct Status {
    retiring: Cell<bool>,
    stopped: Cell<bool>,
    count: Option<num::NonZero<u32>>,
    /// Aggregated option-stage failure, if any.
    error: Option<Errno>,
}

impl<E: Copy> Default for Record<E> {
    fn default() -> Self {
        Self {
            target: None,
            status: Status {
                retiring: Cell::new(false),
                stopped: Cell::new(false),
                count: None,
                error: None,
            },
            connect: None,
        }
    }
}

#[derive(Debug)]
pub struct Table<E: Copy, const N: usize> {
    states: forward::Store<Record<E>, Values<N>>,
}

pub(in crate::ring) enum Ready<V, T> {
    Submit(V, socket::Deferred<Slot>, T),
    Cancelled(T),
}

type Next<V, T, E> = Result<Option<Ready<V, T>>, E>;
type Native<T, L> = <Backend as engine::raw::Native>::Ring<T, L>;
type Retirement<T, L> = <Native<T, L> as Port<T>>::Retirement;

impl<E: Copy, const N: usize> Table<E, N> {
    pub fn retire<'d, T: Codec, L: buffer::Receive>(
        &mut self,
        ring: &mut <Backend as engine::raw::Native>::Ring<T, L>,
        slot: Slot,
        entry: &Kind<
            <T::Context as host::Context>::Close<'d>,
            <T::Context as host::Context>::Retire<'d>,
        >,
    ) -> Result<Poll<Retirement<T, L>>, crate::ring::Reject>
    where
        T::Context: host::Context<Key = E>,
    {
        if let Some(state) = self.states.get(slot.index())
            && state.target.is_some()
        {
            if !state.status.retiring.get() {
                let vacancy = match ring.submission().try_one() {
                    Ok(vacancy) => vacancy,
                    Err(error) => return error.pending(),
                };
                let target = target::<T>(slot);
                admit::Service::cancel::<true>(vacancy, T::tuning(target), T::cancel_tune(target))?;
                state.status.retiring.set(true);
                state.status.stopped.set(true);
            }
            return Ok(Poll::Pending);
        }
        let queue = ring.submission();
        let result = match entry {
            Kind::Close(close) => queue.try_submit(&[
                Backend::shutdown(slot, T::prepare()),
                Backend::close(slot, T::close(T::Close::new(close))),
            ]),
            Kind::Retire(retire) => queue.try_retire(
                slot,
                Backend::close(slot, T::close(T::Close::retire(retire))),
            ),
        };
        match result {
            Ok(state) => Ok(state),
            Err(error) => error.pending(),
        }
    }

    pub(in crate::ring) fn begin(
        &mut self,
        slot: Slot,
        target: E,
        count: num::NonZero<u32>,
        connect: Option<socket::Deferred<Slot>>,
    ) -> &[Cell<std::ffi::c_int>; N] {
        let Some(mut entry) = self.states.entry(slot.index()) else {
            unreachable!("slot");
        };
        let state = entry.get_mut();
        state.target = Some(target);
        state.status.count = Some(count);
        state.status.error = None;
        state.connect = connect;
        &entry.into_row().aux().0
    }

    pub fn try_new(capacity: num::NonZero<u32>) -> Result<Self, alloc::Error> {
        const {
            assert!(mem::align_of::<Self>() == mem::align_of::<Box<[State<E, N>]>>());
        };
        Ok(Self {
            states: forward::Store::try_new(capacity)?,
        })
    }

    pub fn retry_cancel(&mut self, index: u32) {
        if let Some(state) = self.states.get(index) {
            state.status.retiring.set(false);
        }
    }

    pub fn is_quiescent(&self) -> bool {
        self.states.iter().all(|state| state.target.is_none())
    }
}

const _: () = {
    assert!(std::mem::size_of::<Table<u64, 7>>() == 3 * std::mem::size_of::<usize>());
    assert!(mem::size_of::<Status>() == 12);
    assert!(mem::size_of::<State<num::NonZero<u64>, 7>>() == 72);
};

impl<E: Copy, const N: usize> Table<E, N> {
    pub(in crate::ring) fn complete(
        &mut self,
        index: u32,
        outcome: &mut Outcome,
    ) -> Result<Option<Terminal<E>>, Violation> {
        let mut entry = self.states.entry(index).ok_or(fault::Violation::Slot)?;
        let state = entry.get_mut();
        let result = outcome.unit().map_err(|cause| {
            if state.target.is_some() {
                fault::Violation::Outcome(cause)
            } else {
                fault::Violation::Control
            }
        })?;
        let status = &mut state.status;
        let result = if let Some(count) = status.count {
            if let Err(error) = result
                && matches!(status.error, None | Some(Errno::CANCELED))
            {
                status.error = Some(error);
            }
            status.count = num::NonZero::new(count.get() - 1);
            if status.count.is_some() {
                return Ok(None);
            }
            if let Some(failure) = status.error {
                *outcome = Outcome::from_error(failure);
                Err(Connect::Option(failure))
            } else if status.stopped.get() {
                *outcome = Outcome::from_error(Errno::CANCELED);
                Err(Connect::Connect(Errno::CANCELED))
            } else if state.connect.is_some() {
                entry.mark();
                return Ok(None);
            } else {
                Ok(())
            }
        } else {
            result.map_err(Connect::Connect)
        };
        let target = state.target.take().ok_or(fault::Violation::Control)?;
        status.retiring.set(false);
        status.stopped.set(false);
        Ok(Some((target, result)))
    }

    pub(in crate::ring) fn next<'q, T: Codec, Q: Queue<'q, T, Slot = Slot>>(
        &mut self,
        queue: Q,
    ) -> Next<Q::Vacancy, T::Tuning, Q::Reject>
    where
        T::Context: host::Context<Key = E>,
    {
        let Some(front) = self.states.front() else {
            return Ok(None);
        };
        if front.get().status.stopped.get() {
            let index = front.pop().index();
            return Ok(Some(Ready::Cancelled(from_index::<T>(index))));
        }
        let vacancy = match queue.try_acquire() {
            Ok(vacancy) => vacancy,
            Err(admit::Error::Full(_)) => return Ok(None),
            Err(admit::Error::Rejected(error)) => return Err(error),
        };
        let Some(entry) = front.pop().get_mut().connect.take() else {
            unreachable!("connect");
        };
        let tune = target::<T>(entry.slot());
        Ok(Some(Ready::Submit(vacancy, entry, tune)))
    }

    pub(in crate::ring) fn has_pending(&self) -> bool {
        !self.states.is_empty()
    }

    pub(in crate::ring) fn cancel_all(&mut self) {
        for state in self.states.iter() {
            if state.target.is_some() {
                state.status.stopped.set(true);
            }
        }
    }
}

impl<E: Copy + Eq, const N: usize> Table<E, N> {
    pub(in crate::ring) fn cancel_at(&mut self, slot: Slot, target: E) -> ControlFlow<()> {
        if let Some(state) = self.states.get(slot.index())
            && state.target == Some(target)
        {
            state.status.stopped.set(true);
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}
