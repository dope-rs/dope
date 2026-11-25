//! Sealed inline readiness state for a task group.

use core::{cell, pin};

use o3::depot::array::{self, bits};

use crate::{
    core::driver::schedule::{
        app,
        ready::task::{self, topology},
    },
    task::storage::slots::Index,
};

#[derive(Clone, Copy)]
#[repr(C, align(8))]
struct State<const N: usize> {
    current: bits::Set<Index<N>, N>,
    next: bits::Set<Index<N>, N>,
    live: bits::Set<Index<N>, N>,
}

pub(super) struct Ready<'d, const N: usize> {
    members: cell::Cell<State<N>>,
    endpoint: topology::Endpoint<'d, Index<N>>,
}

#[repr(transparent)]
pub(super) struct Vacancy<const N: usize>(Index<N>);

impl<const N: usize> Vacancy<N> {
    pub(super) const fn index(&self) -> Index<N> {
        self.0
    }
}

pub(super) struct Drain<'queue, 'd, const N: usize> {
    members: &'queue cell::Cell<State<N>>,
    endpoint: Option<topology::Drain<'queue, 'd, Index<N>>>,
}

pub(super) struct Member<'queue, const N: usize> {
    members: &'queue cell::Cell<State<N>>,
    index: Index<N>,
}

impl<const N: usize> Member<'_, N> {
    pub(super) fn index(&self) -> Index<N> {
        self.index
    }

    pub(super) fn finish(self, claim: task::Reclaim) {
        let mut state = self.members.get();
        // Selection already removed this member from current.
        match claim {
            task::Reclaim::Reusable => state.next.remove(self.index),
            task::Reclaim::Retired => state.next.insert(self.index),
        }
        state.live.remove(self.index);
        self.members.set(state);
    }

    pub(super) fn retry(self) {
        let mut state = self.members.get();
        state.next.insert(self.index);
        self.members.set(state);
    }
}

impl<'queue, 'd, const N: usize> Drain<'queue, 'd, N> {
    pub(super) fn pop(&mut self) -> Option<Member<'queue, N>> {
        let index = if let Some(index) = self.front() {
            self.take(index);
            index
        } else {
            self.endpoint.as_mut()?.pop()?
        };
        Some(Member {
            members: self.members,
            index,
        })
    }

    pub(super) fn next<'turn>(
        &mut self,
        work: app::Work<'turn, 'd>,
    ) -> app::Next<'turn, 'd, Member<'queue, N>, Index<N>> {
        let mut state = self.members.get();
        let (index, permit) = if let Some(index) = state.current.first() {
            let Some(permit) = work.permit() else {
                return app::Next::Exhausted(index);
            };
            state.current.remove(index);
            self.members.set(state);
            (index, permit)
        } else {
            let Some(endpoint) = self.endpoint.as_mut() else {
                return app::Next::Empty;
            };
            match endpoint.next(work) {
                app::Next::Item(index, permit) => (index, permit),
                app::Next::Empty => return app::Next::Empty,
                app::Next::Exhausted(index) => return app::Next::Exhausted(index),
            }
        };
        app::Next::Item(Member { members: self.members, index }, permit)
    }

    fn front(&self) -> Option<Index<N>> {
        self.members.get().current.first()
    }

    fn take(&self, index: Index<N>) {
        let mut state = self.members.get();
        state.current.remove(index);
        self.members.set(state);
    }
}

impl<'d, const N: usize> Ready<'d, N> {
    pub(super) fn try_new(
        parent: task::Parent<'d>,
        live: bits::Set<Index<N>, N>,
    ) -> Result<Self, task::Error> {
        Ok(Self {
            members: cell::Cell::new(State {
                current: bits::Set::EMPTY,
                next: live,
                live,
            }),
            endpoint: topology::Endpoint::try_new(parent)?,
        })
    }

    pub(super) fn vacant(&self) -> Option<Vacancy<N>> {
        let state = self.members.get();
        let index = state.live.union(state.next).complement().first()?;
        Some(Vacancy(index))
    }

    pub(super) fn fill(self: pin::Pin<&Self>, slot: Vacancy<N>) {
        let mut state = self.members.get();
        state.live.insert(slot.0);
        state.next.insert(slot.0);
        self.members.set(state);
    }

    pub(super) fn attach<'a>(
        self: pin::Pin<&'a Self>,
        index: Index<N>,
    ) -> topology::Edge<'a, 'd, Index<N>> {
        self.get_ref().endpoint.attach(index)
    }

    pub(super) fn begin(&self) -> Drain<'_, 'd, N> {
        let mut state = self.members.get();
        if state.current.is_empty() {
            let next = state.next.intersect(state.live);
            if !next.is_empty() {
                state.current = next;
                state.next = state.next.without(state.live);
                self.members.set(state);
            }
        }
        Drain {
            members: &self.members,
            endpoint: self.endpoint.drain(),
        }
    }

    pub(super) fn is_ready(&self) -> bool {
        let state = self.members.get();
        let ready = state.current.union(state.next).intersect(state.live);
        !ready.is_empty() || !self.endpoint.is_empty()
    }

    pub(super) fn len(&self) -> array::Len<N> {
        self.live().len()
    }

    pub(super) fn live(&self) -> bits::Set<Index<N>, N> {
        self.members.get().live
    }
}

const _: () = {
    assert!(core::mem::size_of::<State<16>>() == core::mem::size_of::<u64>());
    assert!(core::mem::align_of::<State<16>>() == core::mem::align_of::<u64>());
    assert!(core::mem::size_of::<cell::Cell<State<16>>>() == core::mem::size_of::<u64>());
    assert!(core::mem::size_of::<Ready<'static, 16>>() == 3 * core::mem::size_of::<usize>());
};
