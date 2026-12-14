use crate::network::conn::{Setup, egress::storage::Storage, setup::Native};
use o3::base::num::{Epoch, bounded};
use std::{
    mem::{self, MaybeUninit},
    num::NonZero,
    ptr::NonNull,
};

use crate::network::{
    MAX, Physical, Receive, Resident, Slot, Store, Tail,
    conn::{Rearm, egress::reserve::demand, slot::types::Access as _},
    wire,
};
use crate::{Control, Stamp};
use dope_core::driver::{
    self,
    receive::credit::Take,
    retained::flight,
    route::{self, Identity, KeyTag},
    schedule::{clock, maint, ready},
};
use o3::depot::{
    arena::slab::{
        external::{self, errors},
        sibling,
    },
    capacity,
    heap::{self, keyed},
    map::Entry,
    queue::indexed::fifo,
};

use crate::network::wire::{
    open::Runtime as _,
    receive::{Policy, reserve::Kind as _},
};
use pending::node::Node;
use recv::{input, storage::queue::Ops as _};

pub mod change;
mod key;
pub mod pending;
pub mod recv;
pub mod send;
pub use key::Key;
pub(crate) use key::Keyspace;

type QueueIndex = bounded::raw::U32<0, MAX>;
type Rearms = fifo::List<(), QueueIndex>;
type Pending<'d, ID> = sibling::Pending<Node<'d, ID>, MAX>;

const PARTITIONS: usize = 2;
type Slab<T, ID, C> = sibling::Table<external::Exclusive<T, Epoch, ID, PARTITIONS>, C>;

type Lookup<T, ID> = Result<T, errors::Lookup<Epoch, ID>>;

type Selected<'a, 'w, 'd, ID, W, S, M, C, N = Setup<'d>> = (
    Slot<'a, 'w, 'd, ID, W, S, M, N>,
    Receive<'a, 'd, ID, W, M, C>,
);

pub(crate) struct Io<'a, 'd, ID: Identity, E, R> {
    pub(crate) flights: &'a flight::raw::Slots<'d, ID>,
    pub(crate) egress: &'a mut E,
    pub(crate) runtime: &'a mut R,
    pub(crate) pending: &'a pending::Queue<'d, ID>,
}

impl<'d, ID: Identity, E, R> Io<'_, 'd, ID, E, R> {
    pub(crate) fn reborrow(&mut self) -> Io<'_, 'd, ID, E, R> {
        Io {
            flights: self.flights,
            egress: self.egress,
            runtime: self.runtime,
            pending: self.pending,
        }
    }
}

type Parts<'a, 'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C, N> = (
    &'a mut Resident<'w, 'd, ID, W, S, M, C, N>,
    Io<'a, 'd, ID, Storage<'d, ID, B, K, IOV, D, O>, <W as wire::Spec>::Runtime<'w, 'd, ID>>,
);

type Admission<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C, N, X> = Result<
    (
        change::Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N, X>,
        flight::Need<ID>,
    ),
    dope_net::Resource,
>;

pub(crate) struct Connections<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    C = (),
    N = Setup<'d>,
> {
    pub(crate) keys: Keyspace<'d, ID>,
    pub(crate) driver: driver::Reference<'d>,
    pub(crate) flights: flight::raw::Slots<'d, ID>,
    pub(crate) slab: Resident<'w, 'd, ID, W, S, M, C, N>,
    pub(crate) egress: Storage<'d, ID, B, K, IOV, D, O>,
    pub(crate) runtime: W::Runtime<'w, 'd, ID>,
    pub(crate) pending: pending::Queue<'d, ID>,
}

impl<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C, N>
    Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    K: Copy,
    D: demand::Mode,
    N: Native<'d>,
{
    pub(crate) fn parts(&mut self) -> Parts<'_, 'w, 'd, ID, W, S, M, B, K, IOV, D, O, C, N> {
        (
            &mut self.slab,
            Io {
                flights: &self.flights,
                egress: &mut self.egress,
                runtime: &mut self.runtime,
                pending: &self.pending,
            },
        )
    }

    pub(crate) fn is_send_idle(&self) -> bool {
        self.pending.is_empty() && !self.pending.can_wake::<W>(&self.runtime)
    }

    pub(crate) fn take_pending(&self) -> Option<pending::Batch<'d, ID>> {
        if self.pending.can_wake::<W>(&self.runtime) {
            self.pending.release_send();
        }
        self.pending.take()
    }

    pub(crate) fn retry_recv(&mut self, work: maint::Work<'_, 'd>) -> Option<NonZero<usize>> {
        self.runtime.retry_ready(work).continue_value()?;
        NonZero::new(self.slab.pending())
    }

    pub(crate) fn resume_recv(
        &mut self,
        target: route::Target<'d, ID>,
    ) -> Lookup<ready::Target<'d>, ID> {
        let Self {
            slab,
            runtime,
            pending,
            ..
        } = self;
        let (mut entry, mut recv) = slab.try_entry(target)?;
        let ((native, (_, slot)), _) = entry.get_mut();
        if !slot.is_recv_done() && slot.engine.recv.arm.returned().is_needed() {
            recv.rearm.queue();
        }
        if let Take::Ready(wake) = recv.storage.take_credit() {
            let closing = slot.engine.lifecycle.is_closing();
            if !slot.terminal.is_read_done()
                && slot
                    .engine
                    .recv
                    .resume(closing)
                    .is_some_and(Rearm::is_needed)
                && !recv.storage.has_queued()
            {
                recv.rearm.queue();
            }
            <<W as wire::Spec>::Receive as Policy<W>>::Reserve::returned::<ID>(wake, &mut *runtime);
            if closing {
                pending.bound(recv.rearm.key()).wake();
            }
        }
        Ok(native.wake_target())
    }
}

type Priority<'d, K> = (clock::Deadline<'d>, K);
type LanePtr<L> = NonNull<MaybeUninit<L>>;

pub(crate) struct Timers<'d, ID: Identity, K, L>(
    keyed::Table<Stamp, Priority<'d, K>, MaybeUninit<L>, LanePtr<L>, capacity::Count, true, true>,
    route::Space<'d, ID>,
);
pub(crate) struct TimerSlot<'a, 'd, ID: Identity, K, L, I = u32>(
    keyed::Row<
        'a,
        Stamp,
        Priority<'d, K>,
        MaybeUninit<L>,
        LanePtr<L>,
        I,
        capacity::Count,
        true,
        true,
    >,
    route::Space<'d, ID>,
);
pub(crate) enum TimerEntry<'a, 'd, ID: Identity, K, L> {
    Occupied(TimerSlot<'a, 'd, ID, K, L>),
    Vacant(TimerSlot<'a, 'd, ID, K, L, ()>),
}

impl<'d, ID: Identity, K: Copy + Ord, L: Copy> Timers<'d, ID, K, L> {
    pub(crate) fn try_new(
        cap: capacity::Count,
        space: route::Space<'d, ID>,
    ) -> Result<Self, heap::Error> {
        Ok(Self(keyed::Table::try_lanes(cap)?, space))
    }

    pub(crate) fn entry(
        &mut self,
        source: &Control<'_, 'd, ID, impl wire::Spec, impl Native<'d>>,
    ) -> TimerEntry<'_, 'd, ID, K, L> {
        match self.0.try_entry(source.fields().key().stamp()) {
            Ok(Entry::Occupied(row)) => TimerEntry::Occupied(TimerSlot(row, self.1)),
            Ok(Entry::Vacant(row)) => TimerEntry::Vacant(TimerSlot(row, self.1)),
            Err(_) => unreachable!("timer"),
        }
    }

    pub(crate) fn earliest(&self) -> Option<clock::Deadline<'d>> {
        self.0.first().map(|(_key, (at, _kind))| at)
    }

    pub(crate) fn due(
        &mut self,
        now: clock::Moment<'d>,
    ) -> Option<(TimerSlot<'_, 'd, ID, K, L>, Priority<'d, K>)> {
        let head = self.0.first_mut().filter(|head| head.priority.0 <= now)?;
        Some((TimerSlot(head.row, self.1), head.priority))
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy> TimerEntry<'a, 'd, ID, K, L> {
    pub(crate) fn lane(&mut self) -> Option<&mut L> {
        match self {
            Self::Occupied(slot) => Some(slot.lane()),
            Self::Vacant(_) => None,
        }
    }

    pub(crate) fn clear(self) {
        if let Self::Occupied(slot) = self {
            slot.commit(None);
        }
    }

    pub(crate) fn reset(self, head: Priority<'d, K>) -> &'a mut L
    where
        L: Default,
    {
        match self {
            Self::Occupied(slot) => {
                let lane = slot.0.reset(head);
                *lane = L::default();
                lane
            }
            Self::Vacant(slot) => slot.insert(head),
        }
    }
}

impl<'a, 'd, ID: Identity, K: Copy + Ord, L: Copy + Default> TimerSlot<'a, 'd, ID, K, L, ()> {
    pub(crate) fn insert(self, first: Priority<'d, K>) -> &'a mut L {
        self.0.insert_with(first, L::default())
    }
}

pub(crate) fn from_stamp<'d, ID: Identity>(
    space: route::Space<'d, ID>,
    stamp: Stamp,
) -> route::Target<'d, ID> {
    space.bind(stamp.0.into(), stamp.1)
}

impl<'d, ID: Identity, K: Copy + Ord, L: Copy> TimerSlot<'_, 'd, ID, K, L> {
    pub(crate) fn key(&self) -> route::Target<'d, ID> {
        from_stamp(self.1, self.0.key())
    }

    pub(crate) fn value(&self) -> Priority<'d, K> {
        self.0.value()
    }

    pub(crate) fn lane(&mut self) -> &mut L {
        self.0.lane()
    }

    pub(crate) fn replace(self, value: Priority<'d, K>) {
        self.0.replace(value);
    }

    pub(crate) fn commit(self, next: Option<Priority<'d, K>>) {
        self.0.commit(next);
    }
}

const _: () = {
    assert!(mem::size_of::<Physical<'static, KeyTag<0>>>() == mem::size_of::<u32>());
    assert!(mem::align_of::<Physical<'static, KeyTag<0>>>() == mem::align_of::<u32>());
};
