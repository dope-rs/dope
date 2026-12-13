use std::{cell::Cell, mem, num, ops::ControlFlow, task::Poll};

use crate::Backend;
use dope_sys::{
    engine::{self, Port, Queue, admit},
    io::{
        reactor::submit::{Control, Target as _},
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(in crate::ring) enum Missing {
    Slot,
    Vacant,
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
    target: Cell<Option<E>>,
    status: Status,
    connect: Option<socket::Deferred<Slot>>,
}

/// Progress and cancellation of the current option flight.
#[derive(Debug)]
struct Status {
    retiring: Cell<bool>,
    stopped: Cell<bool>,
    phase: Cell<Phase>,
    /// Remaining scalar option completions, live while the option stage runs.
    count: num::NonZero<u32>,
    /// Aggregated option-stage failure, if any.
    error: Option<Outcome>,
}

impl<E: Copy> Default for Record<E> {
    fn default() -> Self {
        Self {
            target: Cell::new(None),
            status: Status {
                retiring: Cell::new(false),
                stopped: Cell::new(false),
                phase: Cell::new(Phase::Idle),
                count: num::NonZero::<u32>::MIN,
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

#[derive(Clone, Copy, Debug)]
enum Phase {
    Idle,
    Options,
    Peer,
}

pub struct Idle<'a, E: Copy, const N: usize>(forward::Entry<'a, Record<E>, Values<N>>);

pub struct Occupied<'a, E: Copy, const N: usize> {
    state: &'a State<E, N>,
    target: E,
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
            && state.target.get().is_some()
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

    pub(in crate::ring) fn admitted(&mut self, slot: Slot) -> Idle<'_, E, N> {
        let Some(entry) = self.states.entry(slot.index()) else {
            unreachable!("slot");
        };
        Idle(entry)
    }

    pub fn try_new(capacity: num::NonZero<u32>) -> Result<Self, alloc::Error> {
        const {
            assert!(mem::align_of::<Self>() == mem::align_of::<Box<[State<E, N>]>>());
        };
        Ok(Self {
            states: forward::Store::try_new(capacity)?,
        })
    }

    pub fn vacant(&mut self, index: u32) -> Option<Idle<'_, E, N>> {
        let entry = self.states.entry(index)?;
        entry.get().target.get().is_none().then_some(Idle(entry))
    }

    pub fn bind(&mut self, index: u32) -> Option<Occupied<'_, E, N>> {
        Occupied::bind(self.states.entry(index)?.into_row())
    }

    pub fn retry_cancel(&mut self, index: u32) {
        if let Some(state) = self.states.get(index) {
            state.status.retiring.set(false);
        }
    }

    pub fn is_quiescent(&self) -> bool {
        self.states.iter().all(|state| state.target.get().is_none())
    }

    pub fn into_storage(self) -> Box<[State<E, N>]> {
        self.states.into_storage()
    }
}

impl<'a, E: Copy, const N: usize> Occupied<'a, E, N> {
    fn bind(state: &'a State<E, N>) -> Option<Self> {
        const {
            assert!(mem::size_of::<Self>() == mem::size_of::<(&State<E, N>, E)>());
            assert!(mem::align_of::<Self>() == mem::align_of::<(&State<E, N>, E)>());
        };
        Some(Self {
            target: state.get().target.get()?,
            state,
        })
    }

    pub fn target(&self) -> E {
        self.target
    }

    pub(in crate::ring) fn is_failed(&self) -> bool {
        self.state.get().status.error.is_some()
    }

    pub(in crate::ring) fn output(&self) -> (usize, u32) {
        match self.state.get().status.phase.get() {
            Phase::Peer => (
                mem::size_of::<[std::ffi::c_int; 3]>(),
                self.state.aux().0[1].get() as u32,
            ),
            Phase::Idle | Phase::Options => (0, 0),
        }
    }

    /// Only the aggregated option terminal or the later CONNECT terminal reaches
    /// the host. Every option CQE is counted even when submission splits links.
    pub fn clear(self) {
        let state = self.state.get();
        state.target.set(None);
        state.status.retiring.set(false);
        state.status.stopped.set(false);
        state.status.phase.set(Phase::Idle);
    }
}

const _: () = {
    assert!(std::mem::size_of::<Table<u64, 7>>() == 3 * std::mem::size_of::<usize>());
    assert!(mem::size_of::<Status>() == 16);
    assert!(mem::size_of::<State<num::NonZero<u64>, 7>>() == 72);
};

impl<'a, E: Copy, const N: usize> Idle<'a, E, N> {
    fn start(
        mut self,
        target: E,
        count: num::NonZero<u32>,
        phase: Phase,
        connect: Option<socket::Deferred<Slot>>,
    ) -> &'a [Cell<std::ffi::c_int>; N] {
        let state = self.0.get_mut();
        state.target.set(Some(target));
        state.status.count = count;
        state.status.phase.set(phase);
        state.status.error = None;
        state.connect = connect;
        &self.0.into_row().aux().0
    }

    pub fn begin(
        self,
        target: E,
        count: num::NonZero<u32>,
        terminal: Option<socket::Deferred<Slot>>,
    ) -> &'a [Cell<std::ffi::c_int>; N] {
        self.start(target, count, Phase::Options, terminal)
    }

    pub(in crate::ring) fn peer(self, target: E) -> &'a [Cell<std::ffi::c_int>; N] {
        self.start(target, num::NonZero::<u32>::MIN, Phase::Peer, None)
    }
}

impl<E: Copy, const N: usize> Table<E, N> {
    pub(in crate::ring) fn complete(
        &mut self,
        index: u32,
        outcome: &mut Outcome,
    ) -> Result<Option<Occupied<'_, E, N>>, Missing> {
        let mut entry = self.states.entry(index).ok_or(Missing::Slot)?;
        let state = entry.get_mut();
        if matches!(state.status.phase.get(), Phase::Options) && outcome.unit().is_ok() {
            if !outcome.is_zero()
                && (state.status.error.is_none()
                    || state.status.error == Some(Outcome::from_error(dope_sys::Errno::CANCELED)))
            {
                state.status.error = Some(*outcome);
            }
            if let Some(count) = num::NonZero::new(state.status.count.get() - 1) {
                state.status.count = count;
                return Ok(None);
            }
            state.status.phase.set(Phase::Idle);
            if let Some(failure) = state.status.error {
                *outcome = failure;
            } else if state.status.stopped.get() {
                *outcome = Outcome::from_error(dope_sys::Errno::CANCELED);
            } else if state.connect.is_some() {
                entry.mark();
                return Ok(None);
            }
        }
        Occupied::bind(entry.into_row())
            .map(Some)
            .ok_or(Missing::Vacant)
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
            if state.target.get().is_some() {
                state.status.stopped.set(true);
            }
        }
    }
}

impl<E: Copy + Eq, const N: usize> Table<E, N> {
    pub(in crate::ring) fn cancel_at(&mut self, slot: Slot, target: E) -> ControlFlow<()> {
        if let Some(state) = self.states.get(slot.index())
            && state.target.get() == Some(target)
        {
            state.status.stopped.set(true);
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    }
}
