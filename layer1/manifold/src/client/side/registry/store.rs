use std::{
    mem::{self, MaybeUninit},
    ptr, task,
};

use dope_core::driver::{
    self,
    route::{Identity, table::bounds::Excluded},
    schedule::{app, maint, ready, ready::wake},
};
use dope_net::link::egress::data;
use o3::{
    depot::{array, queue::indexed::lanes},
    mem::quota,
};

use crate::{
    app::env,
    client::{
        app as application,
        conn::{self, engine::liveness},
        side::{self, registry},
    },
    network::{
        connection::{oneshot, pool},
        wire,
    },
    timing,
};

pub(super) type Table<'d, B, ID> = lanes::Table<pool::Key<'d, ID>, State<'d, B>, 3>;

const QUEUED: array::Index<3> = array::Index::at::<0>();
const ABANDONED: array::Index<3> = array::Index::at::<1>();
const DEFERRED: array::Index<3> = array::Index::at::<2>();

pub(super) struct Pending<'d, B> {
    value: B,
    waiter: Option<wake::Waker<'d>>,
}

pub(super) enum State<'d, B> {
    Queued(Pending<'d, B>),
    InFlight { waiter: Option<wake::Waker<'d>> },
    Settled { result: Result<(), side::Error> },
    Abandoned,
}

impl<'d, B: data::raw::StableOwner<'d> + 'd, ID: Identity> registry::Registry<'d, B, ID> {
    pub fn try_reserve(
        &self,
        target: conn::Id<'d, ID>,
        payload: B,
        waiter: wake::Waker<'d>,
    ) -> Result<(), registry::Rejected<'d, B, ID>> {
        if self.ready.get().is_none() {
            return Err(registry::Rejected {
                target,
                payload,
                waiter,
                cause: registry::Cause::Stale,
            });
        }
        // SAFETY: no user value is destroyed during this thread-local table loan.
        let table = unsafe { &mut *self.slots.get() };
        let vacant = match table.try_vacant(target.key()) {
            Ok(vacant) => vacant,
            Err(cause) => {
                return Err(registry::Rejected {
                    target,
                    payload,
                    waiter,
                    cause: registry::Cause::Slot(cause),
                });
            }
        };
        vacant
            .insert(State::Queued(Pending {
                value: payload,
                waiter: Some(waiter),
            }))
            .move_to_back(QUEUED);
        Ok(())
    }

    pub fn poll(
        &self,
        target: conn::Id<'d, ID>,
        waiter: wake::Waker<'d>,
    ) -> task::Poll<Result<(), side::Error>> {
        // SAFETY: this private loan neither calls user code nor destroys a payload.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut entry) = table.entry(target.key()) else {
            return task::Poll::Ready(Err(side::Error::Stale));
        };
        let result = match entry.get_mut() {
            State::Queued(Pending { waiter: slot, .. }) | State::InFlight { waiter: slot } => {
                *slot = Some(waiter);
                return task::Poll::Pending;
            }
            State::Settled { result } => *result,
            State::Abandoned => return task::Poll::Ready(Err(side::Error::Stale)),
        };
        entry.remove();
        task::Poll::Ready(result)
    }

    pub fn abandon(&self, target: conn::Id<'d, ID>) {
        // SAFETY: consume the table entry before destroying a user payload.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut entry) = table.entry(target.key()) else {
            return;
        };
        match mem::replace(entry.get_mut(), State::Abandoned) {
            State::Queued(Pending {
                value: _payload, ..
            }) => entry.unlink::<true>(),
            State::Settled { .. } => entry.unlink::<true>(),
            State::InFlight { .. } => entry.move_to_back(ABANDONED),
            State::Abandoned => {}
        }
    }

    pub(in crate::client) fn pending(&self) -> registry::Pending {
        // SAFETY: this thread-local read invokes no user code.
        let table = unsafe { &*self.slots.get() };
        registry::Pending {
            ready: !table.is_vacant(QUEUED),
            deferred: !table.is_vacant(DEFERRED),
            cancel: !table.is_vacant(ABANDONED),
        }
    }

    pub(in crate::client) fn retry(&self, work: maint::Work<'_, 'd>) {
        while let Some(lease) = work.lease() {
            // SAFETY: the table loan ends before the next external operation.
            let table = unsafe { &mut *self.slots.get() };
            let Some(mut front) = table.front(DEFERRED) else {
                break;
            };
            front.move_to_back(QUEUED);
            let () = lease.into_parts().1;
        }
    }

    pub(in crate::client) fn complete(
        &self,
        ticket: side::Ticket<'d, ID>,
        result: Result<(), side::Error>,
    ) {
        let waiter = {
            // SAFETY: no payload is present in either consumed state.
            let table = unsafe { &mut *self.slots.get() };
            let Some(mut entry) = table.entry(ticket.target().key()) else {
                return;
            };
            match entry.get_mut() {
                State::InFlight { waiter } => {
                    let waiter = waiter.take();
                    *entry.get_mut() = State::Settled { result };
                    waiter
                }
                State::Abandoned => {
                    entry.remove();
                    None
                }
                State::Queued(_) | State::Settled { .. } => None,
            }
        };
        if let Some(waiter) = waiter {
            waiter.wake();
        }
    }

    pub(in crate::client) fn take_cancel<'turn>(
        &self,
        work: maint::Work<'turn, 'd>,
    ) -> quota::Admission<side::Cancellation<'d, ID>> {
        let Some(lease) = work.lease() else {
            return quota::Admission::Exhausted;
        };
        // SAFETY: abandoned entries contain no user payload.
        let table = unsafe { &mut *self.slots.get() };
        let Some(front) = table.front(ABANDONED) else {
            return quota::Admission::Empty;
        };
        let target = conn::Id::from_key(front.key());
        front.unlink::<false>();
        let () = lease.into_parts().1;
        quota::Admission::Item(side::Cancellation { target })
    }

    pub(in crate::client) fn end_cancel(
        &self,
        cancel: side::Cancellation<'d, ID>,
        ticket: Option<side::Ticket<'d, ID>>,
    ) {
        let target = cancel.target();
        self.end(cancel, Ok(()));
        if let Some(ticket) = ticket.filter(|ticket| ticket.target() != target) {
            self.complete(ticket, Err(side::Error::Stale));
        }
    }

    pub(in crate::client) fn fail_cancel(
        &self,
        cancel: side::Cancellation<'d, ID>,
        cause: Excluded,
    ) {
        self.end(cancel, Err(side::Error::Route(cause)));
    }

    fn end(&self, cancel: side::Cancellation<'d, ID>, result: Result<(), side::Error>) {
        // SAFETY: only the payload-free abandoned state is consumed here.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut entry) = table.entry(cancel.target().key()) else {
            return;
        };
        if matches!(entry.get_mut(), State::Abandoned) {
            match result {
                Ok(()) => {
                    entry.remove();
                }
                Err(error) => *entry.get_mut() = State::Settled { result: Err(error) },
            }
        }
    }

    pub(in crate::client) fn reject(&self) -> registry::Rejection {
        let (payload, waiter) = {
            // SAFETY: the user payload leaves this loan before its destructor runs.
            let table = unsafe { &mut *self.slots.get() };
            let lane = if table.is_vacant(QUEUED) {
                DEFERRED
            } else {
                QUEUED
            };
            let Some(mut front) = table.front(lane) else {
                return registry::Rejection::Empty;
            };
            let pointer = ptr::from_mut(front.get_mut());
            let State::Queued(pending) = (unsafe { &mut *pointer }) else {
                return registry::Rejection::Empty;
            };
            let Pending { value, waiter } = unsafe { ptr::read(pending) };
            unsafe {
                pointer.write(State::Settled {
                    result: Err(side::Error::IntakeClosed),
                });
            }
            front.unlink::<false>();
            (value, waiter)
        };
        drop(payload);
        if let Some(waiter) = waiter {
            waiter.wake();
        }
        registry::Rejection::Settled
    }

    pub(in crate::client) fn submit<'r, 'w, A, E>(
        &'r self,
        links: &mut liveness::Links<'w, 'd, ID, A, E>,
        liveness: &mut liveness::State<
            'd,
            ID,
            <E::Transport as dope_net::Transport>::Prepared,
            side::Enabled<&'r Self>,
        >,
        work: app::Work<'_, 'd>,
        backoff: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<Result<(), oneshot::Busy>>
    where
        'd: 'w,
        ID: 'd,
        A: application::Application<'w, 'd, E::Wire, ID>,
        A::Continuation: application::resume::Mode<'w, 'd, E::Wire, A, ID>,
        E: env::Spec,
        E::Wire: wire::Spec + 'd,
    {
        let Some(lease) = work.lease() else {
            return quota::Admission::Exhausted;
        };
        if self.ready.get().is_none() {
            return quota::Admission::Empty;
        }
        // SAFETY: the native admission chain invokes no application code.
        // All user Drop and wake operations occur after this table loan ends.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut front) = table.front(QUEUED) else {
            return quota::Admission::Empty;
        };
        let target = conn::Id::from_key(front.key());
        let state_pointer = ptr::from_mut(front.get_mut());
        let State::Queued(pending) = (unsafe { &mut *state_pointer }) else {
            return quota::Admission::Empty;
        };
        let payload_pointer = ptr::NonNull::from(&mut pending.value);
        let waiter_pointer = ptr::from_mut(&mut pending.waiter);
        drop(lease.commit());
        let parameters = match links.pool.slab.get(target.key().parts()) {
            Some(slot) if slot.control.is_connected() => {
                let address = *links.addresses.prepared(&slot.control);
                let options = slot.state.options();
                let now = driver.driver_ref().clock().now();
                match now.try_add(<E::Timing as timing::Policy>::CONNECT_DEADLINE) {
                    Ok(until) => Ok((address, options, until)),
                    Err(cause) => Err(side::Error::ConnectDeadline(cause)),
                }
            }
            _ => Err(side::Error::Stale),
        };
        let (address, options, until) = match parameters {
            Ok(parameters) => parameters,
            Err(cause) => {
                let payload = unsafe { payload_pointer.as_ptr().read() };
                let waiter = unsafe { waiter_pointer.read() };
                unsafe {
                    state_pointer.write(State::InFlight { waiter });
                }
                front.unlink::<false>();
                drop(payload);
                self.complete(side::Ticket { target }, Err(cause));
                return quota::Admission::Item(Ok(()));
            }
        };
        let mut ticket = MaybeUninit::new(side::Ticket { target });
        let authority = ptr::NonNull::from(unsafe { ticket.assume_init_mut() });
        let before = <side::Enabled<&Self> as liveness::Schedule<'d, ID, _>>::earliest(liveness);
        let result = unsafe {
            oneshot::raw::submit(
                &mut liveness.io.io,
                &links.outbound,
                target.key().lane(),
                address,
                options,
                authority,
                payload_pointer,
                until,
                <E::Timing as timing::Policy>::SEND_DEADLINE,
                driver,
            )
        };
        let cause = match result {
            Ok(()) => {
                let waiter = unsafe { waiter_pointer.read() };
                unsafe {
                    state_pointer.write(State::InFlight { waiter });
                }
                front.unlink::<false>();
                liveness.sync(before, backoff);
                return quota::Admission::Item(Ok(()));
            }
            Err(oneshot::Rejection::Busy(cause)) => {
                liveness.sync(before, backoff);
                front.move_to_back(DEFERRED);
                return quota::Admission::Item(Err(cause));
            }
            Err(oneshot::Rejection::Exhausted(cause)) => side::Error::Identity(cause),
            Err(oneshot::Rejection::Rejected(cause)) => {
                side::Error::Delivery(oneshot::Error::Submit(cause))
            }
            Err(oneshot::Rejection::Outside(cause)) => side::Error::Route(cause),
        };
        let payload = unsafe { payload_pointer.as_ptr().read() };
        let waiter = unsafe { waiter_pointer.read() };
        unsafe {
            state_pointer.write(State::InFlight { waiter });
        }
        front.unlink::<false>();
        liveness.sync(before, backoff);
        self.complete(side::Ticket { target }, Err(cause));
        drop(payload);
        quota::Admission::Item(Ok(()))
    }
}
