use std::pin::Pin;

use o3::{
    base::num::Epoch,
    depot::{arena::slab::external, queue::round},
    mem::{Lease, Return, lease},
};

use crate::{
    driver::schedule::ready::node::{binding, owner},
    task::{
        context::wake,
        storage::fixed::schedule::{Ingress, Pool, entry, queue},
    },
};

pub mod owned;

struct Held<'a, 'd, F, T: Copy, S>(
    round::Reservation<'a, entry::Node<'d, F, T>, Epoch, owned::Owner<S>, Ingress<'d>>,
);

impl<'d, F, T: Copy, S> Return for Held<'_, 'd, F, T, S> {
    type Item = binding::Root<'d>;

    fn return_item(self, binding: Self::Item) {
        let state = self.0.state();
        drop((self, binding));
        state.release();
    }
}

pub(super) struct Prepared<'a, 'd, F, T: Copy, S>(Lease<Held<'a, 'd, F, T, S>, lease::Open>);

type Published<'a, 'd, F, T, S> = (external::Key<Epoch>, entry::Record<'a, 'd, F, T, S, true>);

impl<'a, 'd, F, T: Copy, S: 'a> Prepared<'a, 'd, F, T, S> {
    pub(super) fn try_new<D>(
        pool: Pin<&'a mut Pool<'d, F, D, T, S>>,
        input: owner::Owner<S>,
        parent: wake::RootWaker<'d>,
    ) -> Result<Self, queue::Error<S>> {
        let grant = pool.try_grant()?;
        let parent: wake::Waker<'d> = parent.into();
        let admit = parent.0.try_admit()?;
        let slot = grant
            .lane(input.lane().position().into())
            .ok_or(queue::OwnerError::Foreign { owner: input })
            .map_err(queue::Error::Owner)?;
        let state = slot.state();
        state.current(input).map_err(queue::Error::Owner)?;
        let binding = admit.try_bind(slot.owners().context(), slot.index())?;
        state.acquire();
        Ok(Self(Lease::open(Held(slot), binding)))
    }

    pub(super) fn publish(self, fiber: F, target: T) -> Published<'a, 'd, F, T, S> {
        let (Held(slot), binding) = self.0.into_parts();
        let (key, member) = slot.insert(entry::Node {
            fiber,
            binding,
            target,
        });
        (key, entry::Record::new(member))
    }
}
