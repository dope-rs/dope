use std::{net, num::NonZero, ops::ControlFlow};

use dope_core::{
    driver::{
        self, result,
        retained::flight,
        route,
        route::{Identity, kind::Send, table},
        schedule,
        schedule::app,
    },
    io::{datagram, fd::handles, recv},
};
use o3::{
    alloc,
    base::cell::region,
    buffer::{self, bytes::bounded, pool, resident::Budget},
    depot::arena::slab::Vacancy,
};
use plan::bounds;
use send::{flights, owners, pending};

use crate::network::datagram::{RejectCause, Rejected, plan, send};

pub(in crate::network::datagram) struct Sender<
    'd,
    ID: Identity,
    B = pool::Cursor,
    M: send::Mode = send::Plain,
    F = flight::Retained<'d, <ID as route::Materialize<Send>>::With, flights::Backing<'d, B, M>>,
> {
    pub(super) pending: pending::Pending<'d, ID, B, M>,
    pub(super) next: Option<route::Epoch>,
    pub(super) live: u32,
    capacity: table::Capacity,
    budget: Option<Budget<'d>>,
    receive_slot: NonZero<usize>,
    pub(super) flights: F,
    pub(super) space: route::Space<'d, <ID as route::Materialize<Send>>::With>,
    pub(super) phase: send::Phase,
}

impl<ID: Identity, B, M: send::Mode, F> Sender<'_, ID, B, M, F> {
    pub(in crate::network::datagram) fn next_generation(&self) -> Option<route::Epoch> {
        self.pending
            .next_generation()
            .zip(self.next)
            .map(|(queued, flight)| queued.max(flight))
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Sender<'d, ID, B, M> {
    pub(in crate::network::datagram) fn try_new(
        queue: bounds::Pending,
        budget: Option<Budget<'d>>,
        slots: bounds::Flights,
        bytes: NonZero<usize>,
        space: route::Space<'d, <ID as route::Materialize<Send>>::With>,
    ) -> Result<Sender<'d, ID, B, M, ()>, alloc::Error> {
        Ok(Sender {
            pending: pending::Pending::try_new(queue.into_table())?,
            next: Some(route::Epoch::INITIAL),
            live: 0,
            capacity: slots.into_table(),
            budget,
            receive_slot: bytes,
            flights: (),
            space,
            phase: send::Phase::Ready,
        })
    }

    pub(in crate::network::datagram) fn is_accepting(&self) -> bool {
        self.phase.can_accept()
    }

    fn back(&mut self) -> Result<pending::Back<'_, 'd, ID, B, M>, RejectCause> {
        if let Some(cause) = self.phase.rejection() {
            return Err(cause);
        }
        self.pending.back()
    }

    pub(super) fn admit<P: buffer::Residency>(
        &mut self,
        value: &P,
    ) -> Result<pending::Back<'_, 'd, ID, B, M>, RejectCause> {
        let budget = self.budget;
        self.back()?.charge(budget, NonZero::new(value.resident()))
    }

    pub(in crate::network::datagram) fn buffer<P>(
        &mut self,
        value: P,
        addr: net::SocketAddr,
        control: M::Queued,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        P: buffer::Residency + buffer::raw::Source + o3::mem::raw::Convert<B>,
    {
        let entry = match self.admit(&value) {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let value = try_bound(value)?;
        Ok(entry.push(value.into_storage(), addr, control))
    }

    pub(super) fn payload<P, T>(
        &mut self,
        value: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        M: send::Segmented,
        P: buffer::Residency + o3::mem::raw::Convert<datagram::Payload<T>>,
        T: o3::mem::raw::Convert<B>,
    {
        let address = M::address(&addr);
        let entry = match self.admit(&value) {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let value: datagram::Payload<T> = o3::mem::raw::Convert::into(value);
        // SAFETY: conversion preserves the admitted extent, and the queued
        // owner retains its exact payload and segment together through retirement.
        let (payload, segment) = unsafe { value.into_parts() };
        Ok(entry.push(payload.into_storage(), address, M::control(addr, segment)))
    }

    pub(in crate::network::datagram) fn progress(
        &self,
        region: &region::Token<region::Identity<'d>>,
        state: Option<&mut schedule::Waits<'d>>,
    ) -> ControlFlow<()> {
        let pending = !self.pending.is_empty();
        if pending
            && (!self.phase.can_accept()
                || (self.phase == send::Phase::Ready && self.live < self.capacity.count().raw()))
        {
            return ControlFlow::Break(());
        }
        if let Some(waits) = state
            && (pending || self.live != 0)
        {
            waits.event(region.proof());
        }
        ControlFlow::Continue(())
    }

    pub(in crate::network::datagram) fn stop(&mut self) {
        self.phase.stop();
    }

    pub(in crate::network::datagram) fn fail(&mut self, error: result::SubmitError) {
        if self.phase.can_accept() {
            self.phase = send::Phase::Failed(error);
        }
    }

    pub(in crate::network::datagram) fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.live == 0
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Sender<'d, ID, B, M, ()> {
    pub(in crate::network::datagram) fn commit(
        mut self,
        flights: flight::Retained<
            'd,
            <ID as route::Materialize<Send>>::With,
            flights::Backing<'d, B, M>,
        >,
        floor: Option<route::Epoch>,
    ) -> Sender<'d, ID, B, M> {
        self.pending.advance_to(floor);
        self.next = self
            .next
            .zip(floor)
            .map(|(current, floor)| current.max(floor));
        Sender {
            pending: self.pending,
            next: self.next,
            live: self.live,
            capacity: self.capacity,
            budget: self.budget,
            receive_slot: self.receive_slot,
            flights,
            space: self.space,
            phase: self.phase,
        }
    }
}

pub(super) fn try_bound<P: buffer::raw::Source>(
    value: P,
) -> Result<bounded::Value<P>, Rejected<P>> {
    bounded::Value::try_new(value).map_err(|rejected| {
        let (value, error) = rejected.into_parts();
        Rejected::new(value, RejectCause::Transfer(error))
    })
}

mod raw {
    use super::{
        Identity, Rejected, Send, Sender, Vacancy, app, bounded, buffer, driver, flights, handles,
        pending, recv, result, route, send, table,
    };
    use dope_core::{
        driver::retained::{flight, raw::Admission},
        io::socket,
    };
    use std::{mem::MaybeUninit, net, ptr};

    use crate::network::datagram::group;

    impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Sender<'d, ID, B, M> {
        pub(in crate::network::datagram) fn try_receive(
            &mut self,
            value: recv::Lease<'d>,
            addr: net::SocketAddr,
            control: M::Queued,
        ) -> Result<(), Rejected<recv::Lease<'d>>>
        where
            recv::Lease<'d>: o3::mem::raw::Convert<B>,
        {
            let budget = self.budget;
            let size = self.receive_slot;
            let entry = match self.back() {
                Ok(entry) => entry,
                Err(cause) => return Err(Rejected::new(value, cause)),
            };
            let entry = match entry.charge(budget, Some(size)) {
                Ok(entry) => entry,
                Err(cause) => return Err(Rejected::new(value, cause)),
            };
            // SAFETY: the original native Lease carries its unchanged signed completion extent.
            let value = bounded::Value::from_raw(unsafe { bounded::raw::Input::new(value) });
            entry.push(value.into_storage(), addr, control);
            Ok(())
        }

        pub(in crate::network::datagram) fn send(
            &mut self,
            fd: &handles::Datagram<'d>,
            work: app::Work<'_, 'd>,
            driver: &mut driver::Local<'d>,
        ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError> {
            let Some(front) = self.pending.front() else {
                return Ok(None);
            };
            submit(
                front,
                &mut self.next,
                &mut self.live,
                self.capacity,
                &mut self.flights,
                self.space,
                &mut self.phase,
                fd,
                work,
                driver,
            )
        }
    }

    impl<'d, ID: Identity, B: buffer::raw::Source> Sender<'d, ID, B, send::Routed> {
        pub(in crate::network::datagram) fn send_routed(
            &mut self,
            members: &[group::Member<'d, ID>],
            work: app::Work<'_, 'd>,
            driver: &mut driver::Local<'d>,
        ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError> {
            let Some(front) = self.pending.front() else {
                return Ok(None);
            };
            // SAFETY: group admission checked this fixed member domain before
            // storing the slot; the group retains that same member array.
            let fd = &unsafe { members.get_unchecked(front.control().index().get() as usize) }.fd;
            submit(
                front,
                &mut self.next,
                &mut self.live,
                self.capacity,
                &mut self.flights,
                self.space,
                &mut self.phase,
                fd,
                work,
                driver,
            )
        }
    }

    fn submit<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode>(
        front: pending::Front<'_, 'd, ID, B, M>,
        next: &mut Option<route::Epoch>,
        live: &mut u32,
        capacity: table::Capacity,
        ops: &mut flight::Retained<
            'd,
            <ID as route::Materialize<Send>>::With,
            flights::Backing<'d, B, M>,
        >,
        space: route::Space<'d, <ID as route::Materialize<Send>>::With>,
        phase: &mut send::Phase,
        fd: &handles::Datagram<'d>,
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError> {
        match phase {
            send::Phase::Ready => {}
            send::Phase::Deferred => *phase = send::Phase::Ready,
            send::Phase::Failed(_) | send::Phase::Stopped => return Ok(None),
        }
        let Some(credit) = work.lease() else {
            return Ok(None);
        };
        let Some(epoch) = *next else {
            let _permit = credit.commit();
            let error = result::SubmitError::from(Vacancy::IdentityExhausted);
            *phase = send::Phase::Failed(error);
            return Err(error);
        };
        if *live == capacity.count().raw() {
            return Ok(None);
        }
        *next = epoch.checked_add(1);
        let _permit = credit.commit();
        let mut slot = match ops.front() {
            Ok(slot) => slot,
            Err(Vacancy::Full) => {
                *phase = send::Phase::Deferred;
                return Ok(None);
            }
            Err(error) => {
                let error = result::SubmitError::from(error);
                *phase = send::Phase::Failed(error);
                return Err(error);
            }
        };
        let target = space.bind(slot.slot(), epoch).operation::<Send>();
        let admission = match Admission::try_new(&mut *driver) {
            Ok(admission) => admission,
            Err(_) => {
                *phase = send::Phase::Deferred;
                return Ok(None);
            }
        };
        let (queued, value) = front.pop();
        let mut value = value.into_uninit();
        let pointer = value.get_mut().as_mut_ptr();
        // SAFETY: the detached Queued owns this control, consumed once before B initialization.
        let control = M::prepare(unsafe { ptr::addr_of!((*pointer).control).read() });
        let destination = slot.as_mut_ptr();
        // SAFETY: the admitted front owns this exact uninitialized native B.
        // Pop consumed the original Queued; all fields are initialized before publication.
        let mut owned = unsafe {
            socket::Inet::from_std(
                &(*pointer).payload.destination,
                &mut *ptr::addr_of_mut!((*destination).addr).cast::<MaybeUninit<socket::Inet>>(),
            );
            ptr::addr_of_mut!((*destination).payload)
                .write(ptr::addr_of!((*pointer).payload).read());
            ptr::addr_of_mut!((*destination).charge).write(ptr::addr_of!((*pointer).charge).read());
            ptr::addr_of_mut!((*destination).iovs).write(MaybeUninit::uninit());
            ptr::addr_of_mut!((*destination).msg).write(MaybeUninit::uninit());
            ptr::addr_of_mut!((*destination).control).write(control);
            slot.occupy(target)
        };
        let echo = owned.echo();
        let message = owned.get_mut().backing().fill_message();
        // SAFETY: the typed cell now owns the complete immutable message graph.
        // This exact Socket/Group retains its descriptor and typed tail until
        // terminal CQ or quiescence; native publication has no failure return.
        unsafe { admission.send_msg(fd, message, echo) };
        let _ = owned.into_uninit();
        *live += 1;
        Ok(Some(send::Transfer {
            queued,
            flight: target,
        }))
    }
}
