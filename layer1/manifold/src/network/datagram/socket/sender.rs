use dope_core::driver::retained::flight;
use std::{
    borrow::Borrow as _, marker::PhantomData, mem::MaybeUninit, net::SocketAddr, num::NonZero,
    ops::ControlFlow, ptr,
};
use {
    dope_core::{
        dope_sys::io::reactor::event::{Report, kind::Send},
        io::event::net::Owned,
    },
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        self,
        life::finish,
        result, retained,
        route::{self, Identity, table},
        schedule::{self, app, maint},
    },
    io::{datagram, event, fd::handles, socket},
};
use o3::{
    base::cell::region,
    buffer::{self, bytes::bounded, pool},
    depot::arena::slab::Vacancy,
    mem::{self, slot},
};
use send::{flights, owners, pending};

use crate::network::datagram::{RejectCause, Rejected, group, send, socket::Drain};

pub struct Sender<'d, ID: Identity, B = pool::Cursor, M: send::Mode = send::Plain> {
    pub(in crate::network::datagram) pending: pending::Pending<'d, ID, B, M>,
    pub(in crate::network::datagram) next: Option<Epoch>,
    pub(in crate::network::datagram) live: u32,
    capacity: table::Capacity,
    receive_slot: NonZero<usize>,
    pub(in crate::network::datagram) flights: flight::raw::Backing<
        'd,
        <ID as route::Materialize<Send>>::With,
        flights::Backing<'d, B, M>,
    >,
    pub(in crate::network::datagram) space:
        route::Space<'d, <ID as route::Materialize<Send>>::With>,
    pub(in crate::network::datagram) phase: send::Phase,
}

impl<ID: Identity, B, M: send::Mode> Sender<'_, ID, B, M> {
    pub(in crate::network::datagram) fn generation(&self) -> Option<Epoch> {
        self.pending
            .generation()
            .zip(self.next)
            .map(|(queued, flight)| queued.max(flight))
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Sender<'d, ID, B, M> {
    pub(in crate::network::datagram) fn new(
        mut pending: pending::Pending<'d, ID, B, M>,
        capacity: table::Capacity,
        bytes: NonZero<usize>,
        space: route::Space<'d, <ID as route::Materialize<Send>>::With>,
        flights: flight::raw::Backing<
            'd,
            <ID as route::Materialize<Send>>::With,
            flights::Backing<'d, B, M>,
        >,
        floor: Option<Epoch>,
    ) -> Self {
        pending.advance_to(floor);
        Self {
            pending,
            next: floor,
            live: 0,
            capacity,
            receive_slot: bytes,
            flights,
            space,
            phase: send::Phase::Ready,
        }
    }

    pub fn is_accepting(&self) -> bool {
        self.phase.can_accept()
    }

    fn back(&mut self) -> Result<pending::Back<'_, 'd, ID, B, M>, RejectCause> {
        if let Some(cause) = self.phase.rejection() {
            return Err(cause);
        }
        self.pending.back()
    }

    pub(in crate::network::datagram) fn buffer<P>(
        &mut self,
        value: P,
        addr: SocketAddr,
        control: M::Queued,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        P: buffer::Residency + buffer::raw::Source + mem::raw::Convert<B>,
    {
        let entry = match self.back() {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let charge = match entry.charge(NonZero::new(value.resident())) {
            Ok(charge) => charge,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let value = bounded::Value::try_new(value).map_err(|rejected| {
            let (value, error) = rejected.into_parts();
            Rejected::new(value, RejectCause::Transfer(error))
        })?;
        Ok(entry.push(value.into_storage(), addr, control, charge))
    }

    pub fn payload<P, T>(
        &mut self,
        value: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        M: send::Segmented,
        P: buffer::Residency + mem::raw::Convert<datagram::raw::Payload<T>>,
        T: mem::raw::Convert<B>,
    {
        let address = *addr.borrow();
        let entry = match self.back() {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let charge = match entry.charge(NonZero::new(value.resident())) {
            Ok(charge) => charge,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let value: datagram::raw::Payload<T> = mem::raw::Convert::into(value);
        // SAFETY: conversion preserves the admitted extent, and the queued
        // owner retains its exact payload and segment together through retirement.
        let (payload, segment) = unsafe { value.into_parts() };
        Ok(entry.push(
            payload.into_storage(),
            address,
            M::control(addr, segment),
            charge,
        ))
    }

    pub fn complete<'event>(
        &mut self,
        done: event::Member<'event, 'd, Owned<'d>, PhantomData<ID>>,
    ) -> ControlFlow<event::Dispatch<'event, 'd, PhantomData<ID>>, Option<send::Outcome>> {
        let outcome = done.get().outcome().into();
        let entry = match self.flights.complete(done) {
            Ok(Some(entry)) => entry,
            Ok(None) => return ControlFlow::Continue(None),
            Err(done) => return ControlFlow::Break(done.dispatch()),
        };
        drop(entry);
        self.live -= 1;
        ControlFlow::Continue(Some(outcome))
    }

    pub fn retire<'slot>(
        &'slot mut self,
        work: maint::Work<'_, 'd>,
    ) -> Option<(
        owners::Queued<'d, ID>,
        send::Outcome,
        slot::Occupied<'slot, send::Payload<B>>,
    )> {
        if self.phase.can_accept() {
            return None;
        }
        let front = self.pending.front()?;
        let _permit = work.permit()?;
        let (owner, queued) = front.pop();
        Some((owner, self.phase.retirement(), send::Queued::retire(queued)))
    }

    pub fn finish<'turn>(
        &'turn mut self,
        proof: &finish::Finish<'_, 'd, impl Report<Event = crate::Reported>>,
    ) -> Drain<'turn, 'd, ID, B, M> {
        self.phase.stop();
        Drain {
            pending: &mut self.pending,
            slots: self.flights.finish(proof),
            live: &mut self.live,
            space: self.space,
            phase: self.phase,
        }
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

    pub fn is_empty(&self) -> bool {
        self.pending.is_empty() && self.live == 0
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Sender<'d, ID, B, M> {
    pub(in crate::network::datagram) fn try_receive(
        &mut self,
        value: crate::Received<'d>,
        addr: SocketAddr,
        control: M::Queued,
    ) -> Result<(), Rejected<crate::Received<'d>>>
    where
        crate::Received<'d>: mem::raw::Convert<B>,
    {
        let size = self.receive_slot;
        let entry = match self.back() {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let charge = match entry.charge(Some(size)) {
            Ok(charge) => charge,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        // SAFETY: the original native Lease carries its unchanged signed completion extent.
        let value = bounded::Value::from_raw(unsafe { bounded::raw::Input::new(value) });
        entry.push(value.into_storage(), addr, control, charge);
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
    next: &mut Option<Epoch>,
    live: &mut u32,
    capacity: table::Capacity,
    ops: &mut flight::raw::Backing<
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
    let native = match retained::raw::Admission::try_new(&mut *driver) {
        Ok(native) => native,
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
    let backing = slot.as_mut_ptr();
    // SAFETY: the admitted front owns this exact uninitialized native B.
    // Pop consumed the original Queued; all fields are initialized before publication.
    let mut owned = unsafe {
        socket::Inet::from_std(
            &(*pointer).payload.destination,
            &mut *ptr::addr_of_mut!((*backing).addr).cast::<MaybeUninit<socket::Inet>>(),
        );
        ptr::addr_of_mut!((*backing).payload).write(ptr::addr_of!((*pointer).payload).read());
        ptr::addr_of_mut!((*backing).charge).write(ptr::addr_of!((*pointer).charge).read());
        ptr::addr_of_mut!((*backing).iovs).write(MaybeUninit::uninit());
        ptr::addr_of_mut!((*backing).msg).write(MaybeUninit::uninit());
        ptr::addr_of_mut!((*backing).control).write(control);
        slot.occupy(target)
    };
    let echo = owned.echo();
    let message = owned.get_mut().backing().fill_message();
    // SAFETY: the typed cell now owns the complete immutable message graph.
    // This exact Socket/Group retains its descriptor and typed tail until
    // terminal CQ or quiescence; native publication has no failure return.
    unsafe { native.send_msg(fd, message, echo) };
    let _ = owned.into_uninit();
    *live += 1;
    Ok(Some(send::Transfer {
        queued,
        flight: target,
    }))
}
