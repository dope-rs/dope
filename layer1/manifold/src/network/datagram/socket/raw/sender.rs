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
        route::{self, Identity, indices::SlotIndex, lease, table},
        schedule::{self, app, maint},
    },
    io::{datagram, event, fd::handles, socket},
};
use o3::{
    base::cell::region,
    buffer::{self, bytes::bounded, pool, resident::Charge},
    depot::arena::slab::Vacancy,
    mem::{self, slot},
};
use send::{flights, owners, pending};

use crate::network::datagram::{
    Delivery, Flight, RejectCause, Rejected, Tag, group, packet::Packet, send, socket::Drain,
};

type Admission<'a, 'd, ID, B, M> = (pending::Back<'a, 'd, ID, B, M>, Option<Charge<'d>>);

pub struct Sender<'d, ID: Identity, B = pool::Cursor, M: send::Mode = send::Plain> {
    pub(in crate::network::datagram) pending: pending::Pending<'d, ID, B, M>,
    pub(in crate::network::datagram) next: Option<Epoch>,
    pub(in crate::network::datagram) live: u32,
    capacity: table::Capacity,
    receive_slot: NonZero<usize>,
    pub(in crate::network::datagram) flights:
        flight::raw::Backing<'d, Tag<ID, Send>, Flight<'d, B, M>>,
    pub(in crate::network::datagram) space: route::Space<'d, Tag<ID, Send>>,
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
        space: route::Space<'d, Tag<ID, Send>>,
        flights: flight::raw::Backing<'d, Tag<ID, Send>, Flight<'d, B, M>>,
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

    fn admit(
        &mut self,
        value: &impl buffer::Residency,
    ) -> Result<Admission<'_, 'd, ID, B, M>, RejectCause> {
        let entry = self.back()?;
        let charge = entry.charge(NonZero::new(value.resident()))?;
        Ok((entry, charge))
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
        let (entry, charge) = match self.admit(&value) {
            Ok(parts) => parts,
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
        let (entry, charge) = match self.admit(&value) {
            Ok(parts) => parts,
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
    ) -> Delivery<'event, 'd, ID, send::Outcome> {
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
        Some((owner, self.phase.retirement(), queued.split().0))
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

    pub(in crate::network::datagram) fn try_receive<'turn>(
        &mut self,
        packet: Packet<'turn, 'd>,
        addr: SocketAddr,
        control: M::Queued,
    ) -> Result<(), Rejected<Packet<'turn, 'd>>>
    where
        crate::Received<'d>: mem::raw::Convert<B>,
    {
        let size = self.receive_slot;
        let entry = match self.back() {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(packet, cause)),
        };
        let charge = match entry.charge(Some(size)) {
            Ok(charge) => charge,
            Err(cause) => return Err(Rejected::new(packet, cause)),
        };
        // SAFETY: the original lease retains its admitted, signed completion extent.
        let value =
            bounded::Value::from_raw(unsafe { bounded::raw::Input::new(packet.into_lease()) });
        entry.push(value.into_storage(), addr, control, charge);
        Ok(())
    }

    /// # Safety
    /// Keep the installed sender and its original sockets alive through native completion.
    pub(in crate::network::datagram) unsafe fn send(
        &mut self,
        sockets: &(impl Resolve<'d, M::Queued> + ?Sized),
        work: app::Work<'_, 'd>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<send::Transfer<'d, ID>>, result::SubmitError> {
        let Some(front) = self.pending.front() else {
            return Ok(None);
        };
        match self.phase {
            send::Phase::Ready => {}
            send::Phase::Deferred => self.phase = send::Phase::Ready,
            send::Phase::Failed(_) | send::Phase::Stopped => return Ok(None),
        }
        let Some(credit) = work.lease() else {
            return Ok(None);
        };
        let Some(epoch) = self.next else {
            let _permit = credit.commit();
            let error = result::SubmitError::from(Vacancy::IdentityExhausted);
            self.phase = send::Phase::Failed(error);
            return Err(error);
        };
        if self.live == self.capacity.count().raw() {
            return Ok(None);
        }
        self.next = epoch.checked_add(1);
        let _permit = credit.commit();
        let mut slot = match self.flights.front() {
            Ok(slot) => slot,
            Err(Vacancy::Full) => {
                self.phase = send::Phase::Deferred;
                return Ok(None);
            }
            Err(error) => {
                let error = result::SubmitError::from(error);
                self.phase = send::Phase::Failed(error);
                return Err(error);
            }
        };
        let target = self.space.bind(slot.slot(), epoch).operation::<Send>();
        let native = match retained::raw::Admission::try_new(&mut *driver) {
            Ok(native) => native,
            Err(_) => {
                self.phase = send::Phase::Deferred;
                return Ok(None);
            }
        };
        let (queued, entry) = front.pop();
        let (payload, metadata) = entry.split();
        let (charge, control) = metadata.split();
        // SAFETY: the installed sender and its sockets share this admitted control domain.
        let fd = unsafe { sockets.socket(&control) };
        let control = M::prepare(control.into_inner());
        let backing = slot.as_mut_ptr();
        // SAFETY: the detached payload and the vacant native flight are disjoint
        // and exclusively borrowed. Transfer the payload once, then publish all
        // fields together before any kernel pointer into the flight is installed.
        let mut owned = unsafe {
            let message = ptr::addr_of_mut!((*backing).1.1);
            socket::Inet::from_std(
                &payload.destination,
                &mut *ptr::addr_of_mut!((*message).addr).cast::<MaybeUninit<socket::Inet>>(),
            );
            payload
                .into_uninit()
                .get_mut()
                .as_ptr()
                .copy_to_nonoverlapping(ptr::addr_of_mut!((*backing).0), 1);
            ptr::addr_of_mut!((*backing).1.0).write(control);
            ptr::addr_of_mut!((*message).charge).write(charge.into_inner());
            ptr::addr_of_mut!((*message).iovs).write(MaybeUninit::uninit());
            ptr::addr_of_mut!((*message).msg).write(MaybeUninit::uninit());
            slot.occupy(target)
        };
        let echo = owned.echo();
        let message = flights::fill_message::<B, M>(owned.get_mut().backing());
        // SAFETY: the typed cell now owns the complete immutable message graph.
        // This exact Socket/Group retains its descriptor and typed tail until
        // terminal CQ or quiescence; native publication has no failure return.
        unsafe { native.send_msg(fd, message, echo) };
        let _ = owned.into_uninit();
        self.live += 1;
        Ok(Some(send::Transfer {
            queued,
            flight: target,
        }))
    }
}

pub(in crate::network::datagram) trait Resolve<'d, C> {
    /// # Safety
    /// The queued control was admitted by this socket or this exact member array.
    unsafe fn socket(&self, control: &C) -> &handles::Datagram<'d>;
}

impl<'d, ID: Identity, C> Resolve<'d, C> for lease::Owner<'d, ID, handles::Datagram<'d>> {
    unsafe fn socket(&self, _: &C) -> &handles::Datagram<'d> {
        self
    }
}

impl<'d, ID: Identity> Resolve<'d, SlotIndex> for [group::Member<'d, ID>] {
    unsafe fn socket(&self, slot: &SlotIndex) -> &handles::Datagram<'d> {
        // SAFETY: group admission selected this slot from this fixed member array.
        &unsafe { self.get_unchecked(slot.index().get() as usize) }.fd
    }
}
