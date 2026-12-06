use std::{num::NonZero, pin};

use o3::{
    alloc::Error,
    depot::{capacity, queue::links},
};

use crate::{
    driver::schedule::ready::{
        task,
        task::{
            owner,
            topology::{Edge, Slot},
        },
    },
    executor::task::storage::fixed::schedule::{
        self, queue,
        queue::{OwnerError, RetireError},
    },
};

pub(in crate::executor::task::storage) mod raw;

#[pin_project::pin_project(!Unpin)]
pub struct Queue<'d, Source> {
    store: raw::Store<Source>,
    #[pin]
    pub(in crate::executor::task::storage::fixed::schedule) slot: Slot<'d, links::Index>,
}

pub(in crate::executor::task::storage::fixed::schedule) enum Front<'a, 'd, Source> {
    Ready(raw::Entry<'a, 'd, Source>),
    Pending,
}

impl<'d, Source> Front<'_, 'd, Source> {
    pub(in crate::executor::task::storage::fixed::schedule) fn target(
        self,
        pending: &Slot<'d, links::Index>,
    ) -> Option<(links::Index, queue::Wake)> {
        match self {
            Self::Ready(entry) => Some((entry.index, queue::Wake::Ready)),
            Self::Pending => pending.peek().map(|index| (index, queue::Wake::Pending)),
        }
    }
}

pub struct Prepared<'a, 'd, Source> {
    queue: pin::Pin<&'a Queue<'d, Source>>,
    lane: owner::Lane,
}

#[must_use = "enqueue, idle, or detach the resident"]
pub struct Dequeued<'a, 'd, S>(raw::Entry<'a, 'd, S>);

impl<S> Dequeued<'_, '_, S> {
    pub(in crate::executor::task::storage) fn index(&self) -> links::Index {
        self.0.index
    }
}

impl<'a, 'd, S: 'a> schedule::raw::Placement<'a, 'd> for Dequeued<'a, 'd, S> {
    type Source = S;

    fn queue(&self) -> pin::Pin<&'a Queue<'d, S>> {
        self.0.queue
    }

    fn detach(self) {
        let entry = raw::Entry::idle(self);
        entry.queue.store.owner(entry.lane).release();
    }

    fn park(self) -> schedule::raw::Attached<'a, 'd, S> {
        let entry = raw::Entry::idle(self);
        schedule::raw::Attached {
            queue: entry.queue,
            index: entry.index,
        }
    }
}

impl<'a, 'd, Source> Prepared<'a, 'd, Source> {
    pub(in crate::executor::task::storage) fn try_prepare(
        self,
        index: links::Index,
        parent: task::Parent<'d>,
    ) -> Result<(Edge<'a, 'd, links::Index>, Self), task::Error> {
        let edge = self.queue.get_ref().slot.try_attach(parent, index)?;
        Ok((edge, self))
    }
}

impl<Source> Drop for Prepared<'_, '_, Source> {
    fn drop(&mut self) {
        self.queue.store.owner(self.lane).release();
    }
}

impl<'d, Source> Queue<'d, Source> {
    pub(in crate::executor::task::storage) fn try_new(
        tasks: capacity::Count,
        owners: owner::Capacity,
    ) -> Result<Self, Error> {
        Ok(Self {
            store: raw::Store::try_new(tasks, owners)?,
            slot: Slot::new(),
        })
    }

    /// Registers `owner`'s lane for its generation, classifying the exact reasons an
    /// unadmitted identity cannot be registered: a foreign lane, or a generation that
    /// another registration already claimed.
    pub fn register(
        self: pin::Pin<&Self>,
        owner: owner::Owner<Source>,
    ) -> Result<(), OwnerError<Source>> {
        let state = self
            .store
            .get(owner.lane())
            .ok_or(OwnerError::Foreign { owner })?;
        Self::bind_state(state, owner)
    }

    fn bind_state(
        state: &raw::Owner,
        owner: owner::Owner<Source>,
    ) -> Result<(), OwnerError<Source>> {
        let epoch = owner.generation();
        match state.generation.get() {
            None => {
                state.generation.set(Some(epoch));
                Ok(())
            }
            Some(current) if current == epoch => Ok(()),
            Some(current) => Err(OwnerError::Stale {
                owner,
                current: Some(current),
            }),
        }
    }

    fn reserve<'a>(
        self: pin::Pin<&'a Self>,
        lane: owner::Lane,
        state: &raw::Owner,
    ) -> Prepared<'a, 'd, Source> {
        state.bound.set(state.bound.get() + 1);
        Prepared { queue: self, lane }
    }

    pub fn try_retire(
        self: pin::Pin<&Self>,
        owner: owner::Owner<Source>,
    ) -> Result<(), RetireError<Source>> {
        let state = self.current(owner).map_err(RetireError::from)?;
        let Some(tasks) = NonZero::new(state.bound.get()) else {
            state.generation.set(None);
            return Ok(());
        };
        Err(RetireError::Busy {
            owner,
            tasks: queue::Bound::new(tasks),
        })
    }

    /// The exact registered state of `owner`'s lane, or the classified reason the
    /// infallible owner paths cannot be taken: a foreign lane or a stale generation.
    fn current(&self, owner: owner::Owner<Source>) -> Result<&raw::Owner, OwnerError<Source>> {
        let state = self
            .store
            .get(owner.lane())
            .ok_or(OwnerError::Foreign { owner })?;
        if state.generation.get() != Some(owner.generation()) {
            return Err(OwnerError::Stale {
                owner,
                current: state.generation.get(),
            });
        }
        Ok(state)
    }

    pub fn readiness(self: pin::Pin<&Self>, scope: owner::Scope<Source>) -> queue::Wake {
        match self.front_entry(scope) {
            Some(Front::Ready(_)) => queue::Wake::Ready,
            Some(Front::Pending) => queue::Wake::Pending,
            None => queue::Wake::Idle,
        }
    }

    pub(in crate::executor::task::storage) fn front(
        self: pin::Pin<&Self>,
        scope: owner::Scope<Source>,
    ) -> Option<(links::Index, queue::Wake)> {
        self.front_entry(scope)?.target(&self.slot)
    }

    pub(in crate::executor::task::storage::fixed::schedule) fn dequeue<'a>(
        self: pin::Pin<&'a Self>,
        front: Front<'a, 'd, Source>,
        scope: owner::Scope<Source>,
    ) -> (Option<links::Index>, Option<Dequeued<'a, 'd, Source>>) {
        let moved = self.slot.pop().map(|index| {
            let node = self.store.node(index);
            let lane = node.lane;
            if !index.is_linked(&node.hook) {
                raw::Entry::enqueue(Dequeued(raw::Entry {
                    queue: self,
                    lane,
                    index,
                }));
            }
            (lane, index)
        });
        let next = match (front, moved) {
            (Front::Ready(entry), _) => Some(entry.dequeue()),
            (Front::Pending, Some((lane, index))) if !matches!(scope, owner::Scope::Exact(owner) if owner.lane() != lane) => {
                Some(
                    raw::Entry {
                        queue: self,
                        lane,
                        index,
                    }
                    .dequeue(),
                )
            }
            (Front::Pending, _) => None,
        };
        let wake = moved
            .map(|entry| entry.1)
            .filter(|index| next.as_ref().is_none_or(|entry| entry.index() != *index));
        (wake, next)
    }

    /// The fair ring's front lane always has a first resident: activation and deactivation
    /// follow the chain becoming nonempty and empty, so the ring cannot name an empty lane.
    pub(in crate::executor::task::storage::fixed::schedule) fn front_entry(
        self: pin::Pin<&Self>,
        scope: owner::Scope<Source>,
    ) -> Option<Front<'_, 'd, Source>> {
        let selected = match scope {
            owner::Scope::Exact(owner) => {
                let lane = owner.lane();
                let state = self.store.get(lane)?;
                if state.generation.get() != Some(owner.generation()) {
                    return None;
                }
                state.chain.first().map(|index| (lane, index))
            }
            owner::Scope::Any => self.store.front(),
        };
        if let Some((lane, index)) = selected {
            return Some(Front::Ready(raw::Entry {
                queue: self,
                lane,
                index,
            }));
        }
        (!self.slot.is_empty()).then_some(Front::Pending)
    }

    pub(in crate::executor::task::storage) fn try_prepare<'a>(
        self: pin::Pin<&'a Self>,
        index: links::Index,
        owner: owner::Owner<Source>,
        parent: task::Parent<'d>,
    ) -> Result<(Edge<'a, 'd, links::Index>, Prepared<'a, 'd, Source>), queue::Error<Source>> {
        let state = self.current(owner).map_err(queue::Error::Owner)?;
        self.reserve(owner.lane(), state)
            .try_prepare(index, parent)
            .map_err(queue::Error::Task)
    }
}
