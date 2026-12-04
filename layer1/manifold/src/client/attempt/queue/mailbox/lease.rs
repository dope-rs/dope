use std::{
    cell,
    mem::{self, ManuallyDrop, MaybeUninit, size_of},
    task::Poll,
};

use crate::client::attempt::queue::mailbox::{Cancellation, Conflict};
use crate::client::attempt::{self, queue};
use dope_core::{
    driver::{
        route::{Identity, KeyTag},
        schedule::ready::wake,
    },
    executor::task::{self, context},
};

/// Owns one receipt slot and pins its exact attempt generation.
#[must_use = "an attempt must be polled or cancelled"]
pub struct Lease<'source, 'd, T: dope_net::Transport, C, O, ID: Identity = KeyTag<0>> {
    slot: &'source Slot<'d, C, O, ID>,
    lease: ManuallyDrop<queue::Lease<'source, 'd, T, ID>>,
}

impl<'source, 'd, T: dope_net::Transport, C, O, ID: Identity> task::Fiber<'d>
    for Lease<'source, 'd, T, C, O, ID>
{
    type Output = (O, queue::Lease<'source, 'd, T, ID>);

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> Poll<Self::Output> {
        let (this, cx) = call.into_parts();
        let this = this.get_mut();
        match this.slot.poll(cx.completion()) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(outcome) => {
                // SAFETY: the terminal slot transition consumes O once. The owning
                // task drops this Fiber before exposing Output, so the returned
                // queue generation cannot be released or reused before that Drop.
                let lease = unsafe { ManuallyDrop::take(&mut this.lease) };
                Poll::Ready((outcome, lease))
            }
        }
    }
}

impl<'source, 'd, T: dope_net::Transport, C, O, ID: Identity> Lease<'source, 'd, T, C, O, ID> {
    pub fn cancel(self) -> Cancellation<O> {
        let mut this = ManuallyDrop::new(self);
        let outcome = this.slot.cancel();
        // SAFETY: the consumed unpublished-to-task owner retains its queue
        // generation. Payload ownership ended above, before native cancellation.
        let lease = unsafe { ManuallyDrop::take(&mut this.lease) };
        lease.cancel();
        outcome
    }
}

impl<T: dope_net::Transport, C, O, ID: Identity> Drop for Lease<'_, '_, T, C, O, ID> {
    fn drop(&mut self) {
        if let Some(field) = self.slot.take() {
            // SAFETY: taking the active field cleared the header before either Drop.
            unsafe { field.discard(&mut *self.slot.value.get()) };
            // SAFETY: only a live pending or settled payload retains this queue
            // owner. Terminal polling moved it out and cleared the slot before
            // the owning task immediately destroys this Fiber.
            unsafe { ManuallyDrop::drop(&mut self.lease) };
        }
    }
}

#[derive(Clone, Copy)]
enum Field {
    Pending,
    Settled,
}

pub(super) struct Slot<'d, C, O, ID: Identity> {
    key: cell::Cell<Option<attempt::Id<'d, ID>>>,
    state: cell::Cell<Option<Field>>,
    value: cell::UnsafeCell<MaybeUninit<Value<'d, C, O>>>,
}

union Value<'d, C, O> {
    pending: ManuallyDrop<(C, Option<wake::Waker<'d>>)>,
    settled: ManuallyDrop<O>,
}

pub(super) struct Reservation<'a, 'd, C, O, ID: Identity>(&'a Slot<'d, C, O, ID>);

impl<'d, C, O, ID: Identity> Slot<'d, C, O, ID> {
    pub(super) const fn new() -> Self {
        Self {
            key: cell::Cell::new(None),
            state: cell::Cell::new(None),
            value: cell::UnsafeCell::new(MaybeUninit::uninit()),
        }
    }

    pub(super) fn reserve(&self, key: attempt::Id<'d, ID>) -> Reservation<'_, 'd, C, O, ID> {
        self.key.set(Some(key));
        Reservation(self)
    }

    pub(super) fn try_settle(
        &self,
        key: attempt::Id<'d, ID>,
        outcome: O,
    ) -> Result<(C, Option<wake::Waker<'d>>), (Conflict<'d, ID>, O)> {
        let Some(current) = self.key.get() else {
            return Err((Conflict::Vacant(key), outcome));
        };
        match self.state.get() {
            None => return Err((Conflict::Busy(key), outcome)),
            Some(Field::Settled) => return Err((Conflict::Settled { key, current }, outcome)),
            Some(Field::Pending) if current != key => {
                return Err((Conflict::Pending { key, current }, outcome));
            }
            Some(Field::Pending) => {}
        }
        let pointer = self.value.get().cast::<Value<'d, C, O>>();
        // SAFETY: the exact generation owns the pending field. Moving it and
        // writing the outcome runs no user code; publish Settled before returning.
        let result = unsafe {
            let result = ManuallyDrop::into_inner((&raw const (*pointer).pending).read());
            (&raw mut (*pointer).settled).write(ManuallyDrop::new(outcome));
            result
        };
        self.state.set(Some(Field::Settled));
        Ok(result)
    }

    fn poll(&self, waiter: wake::Waker<'d>) -> Poll<O> {
        let pointer = self.value.get().cast::<Value<'d, C, O>>();
        match self.state.get() {
            None => Poll::Pending,
            Some(Field::Pending) => {
                // SAFETY: the lease pins this generation. The copied waker cannot reenter it.
                unsafe { (&mut (*pointer).pending).1 = Some(waiter) };
                Poll::Pending
            }
            Some(Field::Settled) => {
                self.state.set(None);
                self.key.set(None);
                // SAFETY: the settled field is consumed once before exposing the outcome.
                Poll::Ready(ManuallyDrop::into_inner(unsafe {
                    (&raw const (*pointer).settled).read()
                }))
            }
        }
    }

    fn cancel(&self) -> Cancellation<O> {
        let live = self.take();
        let pointer = self.value.get().cast::<Value<'d, C, O>>();
        // SAFETY: the header denies reentrant access before moving or dropping its active field.
        match live {
            Some(Field::Pending) => unsafe { ManuallyDrop::drop(&mut (*pointer).pending) },
            Some(Field::Settled) => {
                return Cancellation::Settled(ManuallyDrop::into_inner(unsafe {
                    (&raw const (*pointer).settled).read()
                }));
            }
            None => {}
        }
        Cancellation::Pending
    }

    fn take(&self) -> Option<Field> {
        let field = self.state.take()?;
        self.key.set(None);
        Some(field)
    }
}

impl Field {
    // SAFETY: field identifies the initialized member of the supplied storage.
    unsafe fn discard<'d, C, O>(self, storage: &mut MaybeUninit<Value<'d, C, O>>) {
        let value = unsafe { storage.assume_init_mut() };
        match self {
            Self::Pending => unsafe { ManuallyDrop::drop(&mut value.pending) },
            Self::Settled => unsafe { ManuallyDrop::drop(&mut value.settled) },
        }
    }
}

impl<'a, 'd, C, O, ID: Identity> Reservation<'a, 'd, C, O, ID> {
    pub(super) fn publish<T: dope_net::Transport>(
        self,
        context: C,
        lease: queue::Lease<'a, 'd, T, ID>,
    ) -> Lease<'a, 'd, T, C, O, ID> {
        let slot = self.0;
        mem::forget(self);
        let pointer = slot.value.get().cast::<Value<'d, C, O>>();
        // SAFETY: the consumed reservation exclusively owns vacant storage.
        unsafe { (&raw mut (*pointer).pending).write(ManuallyDrop::new((context, None))) };
        slot.state.set(Some(Field::Pending));
        Lease {
            slot,
            lease: ManuallyDrop::new(lease),
        }
    }
}

impl<C, O, ID: Identity> Drop for Reservation<'_, '_, C, O, ID> {
    fn drop(&mut self) {
        self.0.key.set(None);
    }
}

impl<C, O, ID: Identity> Drop for Slot<'_, C, O, ID> {
    fn drop(&mut self) {
        if let Some(field) = self.take() {
            // SAFETY: final storage destruction owns the taken active field exclusively.
            unsafe { field.discard(self.value.get_mut()) };
        }
    }
}

const _: () = {
    assert!(
        size_of::<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
            == size_of::<queue::Lease<'static, 'static, dope_net::tcp::Tcp>>() + size_of::<usize>()
    );
    assert!(
        size_of::<Option<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>>()
            == size_of::<Lease<'static, 'static, dope_net::tcp::Tcp, (), ()>>()
    );
};

const _: () = {
    assert!(size_of::<Slot<'static, (), (), KeyTag<0>>>() == 4 * size_of::<usize>());
    assert!(size_of::<Slot<'static, u64, u64, KeyTag<0>>>() == 5 * size_of::<usize>());
};
