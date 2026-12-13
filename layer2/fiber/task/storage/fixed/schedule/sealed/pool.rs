use std::{marker, pin};

use o3::{
    base::num::Epoch,
    depot::{
        arena::slab::{self, external},
        capacity,
        queue::round,
    },
};

use crate::{
    driver::schedule::{app, ready::node::owner},
    task::{
        context::wake,
        storage::{
            Scope,
            fixed::{
                self, Id,
                schedule::{Ingress, entry, queue, queue::Wake, ready::owned, result::Selection},
            },
        },
    },
};

type Grant<'a, 'd, F, T, S> =
    round::Grant<'a, entry::Node<'d, F, T>, Epoch, owned::Owner<S>, Ingress<'d>>;

#[pin_project::pin_project(!Unpin)]
pub struct Pool<'d, F, D, T: Copy = (), Source = T> {
    #[pin]
    slots: round::Anchored<entry::Node<'d, F, T>, Epoch, owned::Owner<Source>, Ingress<'d>>,
    domain: fixed::Marker<'d, D>,
}

impl<'d, F, D, T: Copy, Source> Pool<'d, F, D, T, Source> {
    pub fn try_owned(
        count: capacity::Count,
        owners: owner::Capacity,
    ) -> Result<Self, queue::PrepareError> {
        Ok(Self {
            slots: round::Anchored::try_new(count, owners.count())?,
            domain: marker::PhantomData,
        })
    }

    pub(in crate::task::storage::fixed::schedule) fn try_grant(
        self: pin::Pin<&mut Self>,
    ) -> Result<Grant<'_, 'd, F, T, Source>, slab::Vacancy> {
        self.project().slots.try_grant()
    }

    pub fn owners(self: pin::Pin<&Self>) -> owned::Queue<'_, 'd, Source> {
        owned::Queue::new(self.get_ref().slots.owners())
    }
}

impl<'s, 'a, 'd, F, D, T: Copy, Source> Scope<'s, pin::Pin<&'a mut Pool<'d, F, D, T, Source>>> {
    pub fn try_admit(
        &mut self,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<entry::Admission<'_, 's, 'd, F, D, T, Source>, queue::Error<Source>> {
        entry::Admission::try_new(self.source.as_mut(), self.proof, input, parent)
    }

    pub fn into_admit(
        self,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<entry::Admission<'a, 's, 'd, F, D, T, Source>, queue::Error<Source>> {
        entry::Admission::try_new(self.source, self.proof, input, parent)
    }

    pub fn entry(
        &mut self,
        id: &Id<'s, 'd, D, external::Key<Epoch>>,
    ) -> Option<entry::Record<'_, 'd, F, T, Source>> {
        let member = self
            .source
            .as_mut()
            .project()
            .slots
            .try_occupied(id.key)
            .ok()?;
        Some(entry::Record::new(member))
    }

    pub fn owners(self: pin::Pin<&Self>) -> owned::Queue<'_, 'd, Source> {
        self.get_ref().source.as_ref().owners()
    }
}

impl<'d, F, D, T: Copy, Source> Scope<'_, pin::Pin<&mut Pool<'d, F, D, T, Source>>> {
    pub fn select<'plane, 'turn>(
        self: pin::Pin<&'plane mut Self>,
        scope: owner::Scope<Source>,
        work: app::Work<'turn, 'd>,
    ) -> Selection<'plane, 'turn, 'd, F, T, Source> {
        self.get_mut().source.as_mut().select(scope, work)
    }

    pub fn try_wake(&self, scope: owner::Scope<Source>) -> Wake {
        let peek = self.source.slots.peek(Wake::lane(&scope));
        Wake::notify(scope, peek)
    }
}

impl<'d, F, D, T: Copy, Source> Pool<'d, F, D, T, Source> {
    pub fn select<'plane, 'turn>(
        self: pin::Pin<&'plane mut Self>,
        scope: owner::Scope<Source>,
        work: app::Work<'turn, 'd>,
    ) -> Selection<'plane, 'turn, 'd, F, T, Source> {
        let Some(turn) = self.project().slots.select(Wake::lane(&scope)) else {
            return Selection::Idle;
        };
        if Wake::is_stale(scope, turn.state()) {
            return Selection::Idle;
        }
        let mut pick = turn.front();
        loop {
            let pending = pick.owners().context();
            if pick.is_empty() && pending.is_empty() {
                return Selection::Idle;
            }
            let Some(permit) = work.permit() else {
                let head = match pick.get() {
                    Some(head) => head,
                    None => {
                        let Some(local) = pending.peek() else {
                            return Selection::Idle;
                        };
                        let Ok(head) = pick.try_at(local) else {
                            unreachable!("binding")
                        };
                        head
                    }
                };
                head.binding.parent().wake();
                return Selection::Yielded;
            };
            if let Some(local) = pending.pop() {
                let Ok(peer) = pick.try_append(local) else {
                    unreachable!("binding")
                };
                if let Some(peer) = peer {
                    peer.binding.parent().wake();
                }
            }
            pick = match pick.into_member() {
                Ok(member) => {
                    let state = entry::Record::new(member);
                    return Selection::Ready(entry::Item::new(state, work, permit));
                }
                Err(pick) => pick,
            };
        }
    }
}
