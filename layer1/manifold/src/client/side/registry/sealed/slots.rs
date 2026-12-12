use std::{
    cell::{Cell, UnsafeCell},
    mem::{self, MaybeUninit},
    ptr, task,
};

use dope_core::driver::{
    self,
    route::{
        Identity, KeyTag,
        table::{bounds::Excluded, conn::Capacity},
    },
    schedule::{app::Work, maint, ready, ready::wake},
};
use dope_core::{dope_sys::io::reactor::event::Report, driver::life, io::socket::Prepared};
use dope_net::link::egress::data;
use o3::{
    alloc,
    depot::{
        array,
        map::{self, keyed::exact},
        queue::indexed::lanes,
    },
    mem::quota,
};

use crate::{
    app::env,
    client::{app, conn, conn::engine::liveness, side},
    network::{
        conn::{oneshot, pool},
        wire,
    },
    timing,
};

pub(in crate::client) enum Rejection {
    Empty,
    Settled,
}

#[repr(u8)]
pub(in crate::client) enum Queue {
    Empty,
    Pending,
}

pub(in crate::client) struct Pending {
    pub ready: bool,
    pub deferred: bool,
    pub cancel: bool,
}

impl Pending {
    pub(in crate::client) fn intake(&self) -> Queue {
        if self.ready || self.deferred {
            Queue::Pending
        } else {
            Queue::Empty
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Queue>() == mem::size_of::<bool>());
    assert!(mem::align_of::<Queue>() == mem::align_of::<bool>());
};

#[derive(Debug, Eq, PartialEq)]
pub enum Cause<'d, ID: Identity = KeyTag<0>> {
    Stale,
    Slot(exact::Refusal<pool::Key<'d, ID>>),
}

#[must_use]
pub struct Rejected<'d, B, ID: Identity = KeyTag<0>> {
    target: conn::Id<'d, ID>,
    payload: B,
    waiter: wake::Waker<'d>,
    cause: Cause<'d, ID>,
}

impl<'d, B, ID: Identity> Rejected<'d, B, ID> {
    pub const fn cause(&self) -> &Cause<'d, ID> {
        &self.cause
    }

    pub fn into_parts(self) -> (conn::Id<'d, ID>, B, wake::Waker<'d>) {
        (self.target, self.payload, self.waiter)
    }
}

pub struct Table<'d, B: data::raw::StableOwner<'d> + 'd, ID: Identity = KeyTag<0>> {
    slots: UnsafeCell<lanes::Table<pool::Key<'d, ID>, State<'d, B>, 3>>,
    ready: Cell<Option<ready::Target<'d>>>,
}

impl<'d, B: data::raw::StableOwner<'d> + 'd, ID: Identity> Table<'d, B, ID> {
    pub fn try_new(capacity: Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: UnsafeCell::new(lanes::Table::try_new(map::Plan::from_bounded(
                capacity.bounded(),
            ))?),
            ready: Cell::new(None),
        })
    }

    pub fn ready_target(&self) -> Option<ready::Target<'d>> {
        self.ready.get()
    }

    pub(in crate::client) fn start(&self, target: ready::Target<'d>) {
        self.ready.set(Some(target));
    }

    pub(in crate::client) fn close_intake(&self) {
        self.ready.set(None);
    }

    pub(in crate::client::side) fn native<'a, P: Prepared, R: Report<Event = crate::Reported>>(
        timers: &'a mut liveness::State<'d, ID, P, side::Enabled<&Self>>,
        driver: &'a mut life::Lifecycle<'d, R>,
    ) -> oneshot::raw::Io<'a, 'd, ID, side::Ticket<'d, ID>, P, B, R>
    where
        ID: 'd,
    {
        // SAFETY: the installed connector retains this pool until native completion or quiescence.
        unsafe { oneshot::raw::Io::new(&mut timers.io.io, driver) }
    }
}

const QUEUED: array::Index<3> = array::Index::at::<0>();
const ABANDONED: array::Index<3> = array::Index::at::<1>();
const DEFERRED: array::Index<3> = array::Index::at::<2>();

enum State<'d, B> {
    Queued { value: B, waiter: wake::Waker<'d> },
    InFlight(wake::Waker<'d>),
    Settled(Result<(), side::Error>),
    Abandoned,
}

impl<'d, B: data::raw::StableOwner<'d> + 'd, ID: Identity> Table<'d, B, ID> {
    pub fn try_reserve(
        &self,
        target: conn::Id<'d, ID>,
        payload: B,
        waiter: wake::Waker<'d>,
    ) -> Result<(), Rejected<'d, B, ID>> {
        let cause = if self.ready.get().is_some() {
            // SAFETY: admission neither calls user code nor destroys a payload.
            let table = unsafe { &mut *self.slots.get() };
            match table.try_vacant(target.key()) {
                Ok(vacant) => {
                    vacant
                        .insert(State::Queued {
                            value: payload,
                            waiter,
                        })
                        .move_to_back(QUEUED);
                    return Ok(());
                }
                Err(cause) => Cause::Slot(cause),
            }
        } else {
            Cause::Stale
        };
        Err(Rejected {
            target,
            payload,
            waiter,
            cause,
        })
    }

    pub fn poll(
        &self,
        target: conn::Id<'d, ID>,
        waiter: wake::Waker<'d>,
    ) -> task::Poll<Result<(), side::Error>> {
        // SAFETY: this private loan neither calls user code nor destroys a payload.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut entry) = table.occupied(target.key()) else {
            return task::Poll::Ready(Err(side::Error::Stale));
        };
        let result = match entry.get_mut() {
            State::Queued { waiter: slot, .. } | State::InFlight(slot) => {
                *slot = waiter;
                return task::Poll::Pending;
            }
            State::Settled(result) => *result,
            State::Abandoned => return task::Poll::Ready(Err(side::Error::Stale)),
        };
        entry.retire();
        task::Poll::Ready(result)
    }

    pub fn abandon(&self, target: conn::Id<'d, ID>) {
        // SAFETY: consume the table entry before destroying a user payload.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut entry) = table.occupied(target.key()) else {
            return;
        };
        match entry.get_mut() {
            State::Queued { .. } | State::Settled(_) => drop(entry.remove()),
            state @ State::InFlight(_) => {
                *state = State::Abandoned;
                entry.move_to_back(ABANDONED);
            }
            State::Abandoned => {}
        }
    }

    pub(in crate::client) fn pending(&self) -> Pending {
        // SAFETY: this thread-local read invokes no user code.
        let table = unsafe { &*self.slots.get() };
        Pending {
            ready: !table.is_vacant(QUEUED),
            deferred: !table.is_vacant(DEFERRED),
            cancel: !table.is_vacant(ABANDONED),
        }
    }

    pub(in crate::client) fn retry(&self, work: maint::Work<'_, 'd>) {
        // SAFETY: moving queued keys and charging their turns cannot call user code.
        let table = unsafe { &mut *self.slots.get() };
        while let Some(lease) = work.lease() {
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
            let Some(mut entry) = table.occupied(ticket.target().key()) else {
                return;
            };
            let state = entry.get_mut();
            match state {
                State::InFlight(waiter) => {
                    let waiter = *waiter;
                    *state = State::Settled(result);
                    waiter
                }
                State::Abandoned => {
                    entry.retire();
                    return;
                }
                State::Queued { .. } | State::Settled(_) => return,
            }
        };
        waiter.wake();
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
        let Some(mut front) = table.front(ABANDONED) else {
            return quota::Admission::Empty;
        };
        let target = conn::Id::from_key(front.key());
        front.idle();
        let () = lease.into_parts().1;
        quota::Admission::Item(side::Cancellation { target })
    }

    pub(in crate::client) fn cancel_done(
        &self,
        cancel: side::Cancellation<'d, ID>,
        done: Result<oneshot::Progress<side::Ticket<'d, ID>>, Excluded>,
    ) {
        let target = cancel.target();
        // SAFETY: only the payload-free abandoned state is consumed here.
        let table = unsafe { &mut *self.slots.get() };
        if let Some(mut entry) = table.occupied(target.key())
            && let state @ State::Abandoned = entry.get_mut()
        {
            match &done {
                Ok(_) => entry.retire(),
                Err(cause) => *state = State::Settled(Err(side::Error::Route(*cause))),
            }
        }
        if let Ok(oneshot::Progress::Complete {
            authority: ticket, ..
        }) = done
            && ticket.target() != target
        {
            self.complete(ticket, Err(side::Error::Stale));
        }
    }

    pub(in crate::client) fn reject(&self) -> Rejection {
        let (queued, waiter) = {
            // SAFETY: the user payload leaves this loan before its destructor runs.
            let table = unsafe { &mut *self.slots.get() };
            let mut front = match table.front(QUEUED) {
                Some(front) => front,
                None => match table.front(DEFERRED) {
                    Some(front) => front,
                    None => return Rejection::Empty,
                },
            };
            let state = front.get_mut();
            let State::Queued { waiter, .. } = state else {
                return Rejection::Empty;
            };
            let waiter = *waiter;
            let queued = mem::replace(state, State::Settled(Err(side::Error::IntakeClosed)));
            front.idle();
            (queued, waiter)
        };
        drop(queued);
        waiter.wake();
        Rejection::Settled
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
        work: Work<'_, 'd>,
        backoff: ready::Target<'d>,
        driver: &mut driver::Local<'d>,
    ) -> quota::Admission<Result<(), oneshot::Busy>>
    where
        'd: 'w,
        ID: 'd,
        A: app::Application<'w, 'd, E::Wire, ID>,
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
        // The table loan ends before payload Drop can abandon or repoll this ticket.
        let table = unsafe { &mut *self.slots.get() };
        let Some(mut front) = table.front(QUEUED) else {
            return quota::Admission::Empty;
        };
        let target = conn::Id::from_key(front.key());
        let slot = front.get_mut();
        let State::Queued { value, waiter } = slot else {
            return quota::Admission::Empty;
        };
        let payload = ptr::NonNull::from(value);
        let waiter = *waiter;
        drop(lease.commit());
        let params = match links.destination(target.key()) {
            Some(dest) => {
                let now = driver.driver_ref().clock().now();
                match now.try_add(<E::Timing as timing::Policy>::CONNECT_DEADLINE) {
                    Ok(until) => Ok((dest, until)),
                    Err(cause) => Err(side::Error::ConnectDeadline(cause)),
                }
            }
            None => Err(side::Error::Stale),
        };
        let ((fds, address, conn), until) = match params {
            Ok(params) => params,
            Err(cause) => {
                let queued = mem::replace(slot, State::InFlight(waiter));
                front.idle();
                drop(queued);
                self.complete(side::Ticket { target }, Err(cause));
                return quota::Admission::Item(Ok(()));
            }
        };
        let mut backing = MaybeUninit::new(side::Ticket { target });
        let before = <side::Enabled<&Self> as liveness::Schedule<'d, ID, _>>::earliest(liveness);
        // SAFETY: both owners are initialized. Submission moves them only on success.
        let result = unsafe {
            liveness.io.io.submit(
                fds,
                target.key().lane(),
                oneshot::Request {
                    address,
                    options: conn.options(),
                    authority: ptr::NonNull::from(&mut backing).cast(),
                    payload,
                    connect_deadline: until,
                    send_window: <E::Timing as timing::Policy>::SEND_DEADLINE,
                },
                driver,
            )
        };
        let cause = match result {
            Ok(()) => {
                // SAFETY: the native owner now holds the payload. Do not drop it here.
                unsafe { front.as_mut_ptr().write(State::InFlight(waiter)) };
                front.idle();
                liveness.sync(before, backoff);
                return quota::Admission::Item(Ok(()));
            }
            Err(oneshot::Rejection::Busy(cause)) => {
                front.move_to_back(DEFERRED);
                return quota::Admission::Item(Err(cause));
            }
            Err(oneshot::Rejection::Exhausted(cause)) => side::Error::Identity(cause),
            Err(oneshot::Rejection::Rejected(cause)) => {
                side::Error::Delivery(oneshot::Error::Submit(cause))
            }
            Err(oneshot::Rejection::Outside(cause)) => side::Error::Route(cause),
        };
        let queued = mem::replace(slot, State::Settled(Err(cause)));
        front.idle();
        waiter.wake();
        drop(queued);
        quota::Admission::Item(Ok(()))
    }
}
