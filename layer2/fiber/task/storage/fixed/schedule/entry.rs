use std::{marker::PhantomData, pin, task::Poll};

use o3::{
    base::{cell::region, num::Epoch},
    depot::{arena::slab::external, queue::round},
    mem::{Lease, Return, lease},
};

use crate::{
    driver::{
        self,
        schedule::{
            app,
            ready::node::{binding, owner},
        },
    },
    task::Fiber,
    task::context::{self, PollCall, Requeue, wake},
    task::storage::fixed::Id,
    task::storage::fixed::schedule::{Ingress, Pool, queue, ready, ready::owned},
};

#[pin_project::pin_project]
pub(super) struct Node<'d, F, T: Copy> {
    #[pin]
    pub(super) fiber: F,
    pub(super) binding: binding::Root<'d>,
    pub(super) target: T,
}

pub trait Variant<F> {
    type Value;

    fn wrap(value: Self::Value) -> F;
}

impl<F> Variant<F> for () {
    type Value = F;

    fn wrap(value: F) -> F {
        value
    }
}

pub struct Future<Tag, F, Id> {
    pub tag: Tag,
    pub future: F,
    pub id: Id,
}

#[must_use = "an admission reserves one task until insertion or drop"]
pub struct Admission<'a, 's, 'd, F, D, T: Copy, Source> {
    prepared: ready::Prepared<'a, 'd, F, T, Source>,
    proof: region::Identity<'s>,
    domain: PhantomData<fn(D) -> D>,
}

impl<'a, 's, 'd, F, D, T: Copy, Source: 'a> Admission<'a, 's, 'd, F, D, T, Source> {
    pub(super) fn try_new(
        pool: pin::Pin<&'a mut Pool<'d, F, D, T, Source>>,
        proof: region::Identity<'s>,
        input: owner::Owner<Source>,
        parent: wake::RootWaker<'d>,
    ) -> Result<Self, queue::Error<Source>> {
        Ok(Self {
            prepared: ready::Prepared::try_new(pool, input, parent)?,
            proof,
            domain: PhantomData,
        })
    }

    pub fn insert(self, value: (F, T)) -> Id<'s, 'd, D, external::Key<Epoch>> {
        let (id, state) = self.install::<()>(value.0, value.1);
        Return::return_item(state, ());
        id
    }

    pub fn install<P: Variant<F>>(
        self,
        value: P::Value,
        target: T,
    ) -> Installed<'a, 's, 'd, F, D, T, Source> {
        let (key, state) = self.prepared.publish(P::wrap(value), target);
        (Id::new(key, self.proof), state)
    }
}

type Member<'a, 'd, F, T, S, const D: bool> =
    round::Member<'a, Node<'d, F, T>, Epoch, owned::Owner<S>, D, Ingress<'d>>;

/// The same initialized task allocation with its actual queue custody.
pub struct Record<'a, 'd, F, T: Copy, S = T, const DETACHED: bool = false> {
    member: Member<'a, 'd, F, T, S, DETACHED>,
}

type Installed<'a, 's, 'd, F, D, T, Source> = (
    Id<'s, 'd, D, external::Key<Epoch>>,
    State<'a, 'd, F, T, Source>,
);
type PollParts<'call, 'turn, 'd, S> = (
    Lease<S, lease::Open>,
    context::Context<'call, 'd>,
    app::Permit<'turn, 'd>,
);
type State<'a, 'd, F, T, Source> = Record<'a, 'd, F, T, Source, true>;

pub struct Vacant<'a, 'd, F, T: Copy, S = T, const DETACHED: bool = false> {
    lease: Lease<Ended<Record<'a, 'd, F, T, S, DETACHED>>, lease::Open>,
}

struct Ended<R>(R);

#[must_use = "dropping a selected task returns it to the ready set"]
pub struct Item<'plane, 'turn, 'd, F, T: Copy, Source: 'plane = T> {
    state: Lease<State<'plane, 'd, F, T, Source>, lease::Open>,
    work: app::Work<'turn, 'd>,
    permit: app::Permit<'turn, 'd>,
}

impl<'plane, 'turn, 'd, F: Fiber<'d>, T: Copy, Source: 'plane>
    Item<'plane, 'turn, 'd, F, T, Source>
{
    pub fn poll(self, driver: &mut driver::Local<'d>) -> (T, Poll<F::Output>) {
        let (mut state, mut context, permit) = self.into_parts(driver);
        let result = F::poll(PollCall::from_root(
            state.parts_mut().0.value(),
            context.admitted(permit).into_context(),
        ));
        let requeue = context.into_requeue();
        let state = state.into_parts().0;
        let target = match &result {
            Poll::Ready(_) => state.discard(),
            Poll::Pending if requeue == Requeue::Requested => *state.enqueue().target(),
            Poll::Pending => *state.idle().target(),
        };
        (target, result)
    }
}

impl<'plane, 'turn, 'd, F, T: Copy, Source: 'plane> Item<'plane, 'turn, 'd, F, T, Source> {
    pub(super) fn new(
        state: State<'plane, 'd, F, T, Source>,
        work: app::Work<'turn, 'd>,
        permit: app::Permit<'turn, 'd>,
    ) -> Self {
        Self {
            state: Lease::open(state, ()),
            work,
            permit,
        }
    }

    pub fn into_parts<'call>(
        self,
        driver: &'call mut driver::Local<'d>,
    ) -> PollParts<'call, 'turn, 'd, State<'plane, 'd, F, T, Source>>
    where
        'turn: 'call,
    {
        let Self {
            mut state,
            work,
            permit,
        } = self;
        let (parent, waker) = state.parts_mut().0.member.value().binding.poll();
        let context = context::Context::from_waker(
            wake::Waker::from_parent(waker),
            parent.into(),
            work,
            driver,
        );
        (state, context, permit)
    }
}

impl<'a, 'd, F, T: Copy, S, const D: bool> Record<'a, 'd, F, T, S, D> {
    pub(super) fn new(member: Member<'a, 'd, F, T, S, D>) -> Self {
        Self { member }
    }

    pub fn idle(self) -> Record<'a, 'd, F, T, S> {
        Record::new(self.member.park())
    }

    pub fn owners(&self) -> owned::Queue<'a, 'd, S> {
        owned::Queue::new(self.member.owners())
    }

    pub fn value(&mut self) -> pin::Pin<&mut F> {
        self.member.value().project().fiber
    }

    pub fn target(&mut self) -> &mut T {
        self.member.value().project().target
    }

    pub fn vacate(self) -> Vacant<'a, 'd, F, T, S, D> {
        Vacant {
            lease: Lease::open(Ended(self), ()),
        }
    }

    pub fn discard(mut self) -> T {
        let target = *self.target();
        self.retire();
        target
    }

    fn retire(self) {
        self.member.state().release();
        self.member.discard();
    }
}

impl<'a, 'd, F, T: Copy, S> State<'a, 'd, F, T, S> {
    pub fn enqueue(self) -> Record<'a, 'd, F, T, S> {
        Record::new(self.member.enqueue())
    }
}

impl<'a, 'd, F, T: Copy, S, const D: bool> Vacant<'a, 'd, F, T, S, D> {
    pub fn insert<P: Variant<F>>(self, value: P::Value) -> Record<'a, 'd, F, T, S, D> {
        let (Ended(mut record), ()) = self.lease.into_parts();
        record.value().set(P::wrap(value));
        record
    }
}

impl<F, T: Copy, S, const D: bool> Return for Ended<Record<'_, '_, F, T, S, D>> {
    type Item = ();

    fn return_item(self, (): ()) {
        self.0.retire();
    }
}

impl<F, T: Copy, S> Return for State<'_, '_, F, T, S> {
    type Item = ();

    fn return_item(self, (): ()) {
        self.member.enqueue().value().binding.parent().wake();
    }
}

impl<F, T: Copy, Source> Record<'_, '_, F, T, Source> {
    pub fn try_wake(self, scope: owner::Scope<Source>) -> queue::Wake {
        let peek = self.member.select(queue::Wake::lane(&scope));
        queue::Wake::notify(scope, peek)
    }

    pub fn wake(mut self) {
        let entry = self.member.value();
        wake::Waker::from_parent(entry.project().binding.poll().1).wake();
    }
}
