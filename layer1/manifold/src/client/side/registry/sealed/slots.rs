use std::{cell::Cell, marker::PhantomData, mem, task};

use dope_core::driver::{
    self,
    route::{
        self, Identity, KeyTag,
        table::{bounds::Excluded, conn::Capacity},
    },
    schedule::{app::Work, maint, ready, ready::wake},
};
use dope_core::{dope_sys::io::reactor::event::Report, driver::life, io::socket::Prepared};
use dope_net::link::egress::data;
use o3::{
    alloc,
    depot::{
        map::{self, keyed::exact},
        queue::indexed::lanes::entry,
    },
    mem::quota,
};

use crate::{
    app::env,
    client::{app, conn, conn::engine::liveness, side},
    network::{conn::oneshot, wire},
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
    Slot(exact::Refusal<conn::Id<'d, ID>>),
}

#[must_use]
pub struct Rejected<'d, B, ID: Identity = KeyTag<0>> {
    target: conn::Id<'d, ID>,
    payload: B,
    waiter: wake::Address<'d>,
    cause: Cause<'d, ID>,
}

impl<'d, B, ID: Identity> Rejected<'d, B, ID> {
    pub const fn cause(&self) -> &Cause<'d, ID> {
        &self.cause
    }

    pub fn into_parts(self) -> (conn::Id<'d, ID>, B, wake::Address<'d>) {
        (self.target, self.payload, self.waiter)
    }
}

pub struct Table<'d, B: data::StableOwner<'d> + 'd, ID: Identity = KeyTag<0>> {
    slots: entry::raw::Registry<
        B,
        wake::Address<'d>,
        Result<(), side::Error>,
        { route::SLOT_MASK as u32 },
    >,
    route: PhantomData<fn(ID) -> ID>,
    ready: Cell<Option<ready::Target<'d>>>,
}

impl<'d, B: data::StableOwner<'d> + 'd, ID: Identity> Table<'d, B, ID> {
    pub fn try_new(capacity: Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            slots: entry::raw::Registry::try_new(map::Plan::from_bounded(capacity.bounded()))?,
            ready: Cell::new(None),
            route: PhantomData,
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

impl<'d, B: data::StableOwner<'d> + 'd, ID: Identity> Table<'d, B, ID> {
    pub fn try_reserve(
        &self,
        target: conn::Id<'d, ID>,
        payload: B,
        waiter: wake::Address<'d>,
    ) -> Result<(), Rejected<'d, B, ID>> {
        let (payload, cause) = if self.ready.get().is_some() {
            let key = target.key();
            match self.slots.enqueue(key.stamp(), payload, waiter) {
                Ok(()) => return Ok(()),
                Err(refusal) => {
                    let (payload, cause) = refusal.into_parts();
                    let cause = match cause {
                        exact::Refusal::Outside { index, limit, .. } => exact::Refusal::Outside {
                            key: target,
                            index,
                            limit,
                        },
                        exact::Refusal::Held { stored, .. } => exact::Refusal::Held {
                            key: target,
                            stored: conn::Id::from_stamp(key.target().space(), stored),
                        },
                    };
                    (payload, Cause::Slot(cause))
                }
            }
        } else {
            (payload, Cause::Stale)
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
        waiter: wake::Address<'d>,
    ) -> task::Poll<Result<(), side::Error>> {
        self.slots
            .poll(target.key().stamp(), waiter)
            .unwrap_or(task::Poll::Ready(Err(side::Error::Stale)))
    }

    pub fn abandon(&self, target: conn::Id<'d, ID>) {
        drop(self.slots.abandon(target.key().stamp()));
    }

    pub(in crate::client) fn pending(&self) -> Pending {
        let (ready, deferred, cancel) = self.slots.pending();
        Pending {
            ready,
            deferred,
            cancel,
        }
    }

    pub(in crate::client) fn retry(&self, work: maint::Work<'_, 'd>) {
        while let Some(lease) = work.lease() {
            if self.slots.retry().is_break() {
                break;
            }
            let () = lease.into_parts().1;
        }
    }

    pub(in crate::client) fn complete(
        &self,
        ticket: side::Ticket<'d, ID>,
        result: Result<(), side::Error>,
    ) {
        if let Some(waiter) = self.slots.complete(ticket.target().key().stamp(), result) {
            waiter.wake();
        }
    }

    pub(in crate::client) fn take_cancel<'turn>(
        &self,
        space: route::Space<'d, ID>,
        work: maint::Work<'turn, 'd>,
    ) -> quota::Admission<side::Cancellation<'d, ID>> {
        let Some(lease) = work.lease() else {
            return quota::Admission::Exhausted;
        };
        let Some(key) = self.slots.cancel() else {
            return quota::Admission::Empty;
        };
        let target = conn::Id::from_stamp(space, key);
        let () = lease.into_parts().1;
        quota::Admission::Item(side::Cancellation { target })
    }

    pub(in crate::client) fn cancel_done(
        &self,
        cancel: side::Cancellation<'d, ID>,
        done: Result<oneshot::Progress<side::Ticket<'d, ID>>, Excluded>,
    ) {
        let target = cancel.target();
        let error = match &done {
            Ok(_) => None,
            Err(cause) => Some(Err(side::Error::Route(*cause))),
        };
        self.slots.settle(target.key().stamp(), error);
        if let Ok(oneshot::Progress::Complete {
            authority: ticket, ..
        }) = done
            && ticket.target() != target
        {
            self.complete(ticket, Err(side::Error::Stale));
        }
    }

    pub(in crate::client) fn reject(&self) -> Rejection {
        let Some((queued, waiter)) = self.slots.reject(Err(side::Error::IntakeClosed)) else {
            return Rejection::Empty;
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
        let Some(offer) = self.slots.offer() else {
            return quota::Admission::Empty;
        };
        let target = conn::Id::from_stamp(driver.driver_ref().targets(), offer.key());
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
        let ((fds, address, options), until) = match params {
            Ok(params) => params,
            Err(cause) => {
                drop(offer.submit());
                self.complete(side::Ticket { target }, Err(cause));
                return quota::Admission::Item(Ok(()));
            }
        };
        let before = <side::Enabled<&Self> as liveness::Schedule<'d, ID, _>>::earliest(liveness);
        let result = liveness.io.io.submit(
            fds,
            target.key().lane(),
            offer,
            driver,
            |_offer| address.stream_spec(),
            |offer| oneshot::Request {
                address: *address,
                options: *options,
                authority: side::Ticket { target },
                payload: offer.submit(),
                connect_deadline: until,
                send_window: <E::Timing as timing::Policy>::SEND_DEADLINE,
            },
        );
        let Err((offer, cause)) = result else {
            liveness.sync(before, backoff);
            return quota::Admission::Item(Ok(()));
        };
        let cause = match cause {
            oneshot::Rejection::Busy(cause) => return quota::Admission::Item(Err(cause)),
            oneshot::Rejection::Exhausted(cause) => side::Error::Identity(cause),
            oneshot::Rejection::Rejected(cause) => side::Error::Delivery(cause),
            oneshot::Rejection::Outside(cause) => side::Error::Route(cause),
        };
        let (queued, waiter) = offer.reject(Err(cause));
        if let Some(waiter) = waiter {
            waiter.wake();
        }
        drop(queued);
        quota::Admission::Item(Ok(()))
    }
}
