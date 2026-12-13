use std::{
    borrow::Borrow as _, marker::PhantomData, mem::MaybeUninit, net::SocketAddr, num::NonZero,
    ops::ControlFlow,
};

use dope_core::{
    dope_sys::io::reactor::event::kind::Send,
    driver::{
        self, result,
        retained::{self, flight},
        route::{self, Identity, table},
        schedule::{self, app, maint},
    },
    io::{
        datagram::{payload::Payload, source},
        event::{self, net::Owned},
        fd::handles,
        socket,
    },
};
use o3::{
    base::{Either, cell::region, num::Epoch},
    buffer::{self, bytes::bounded, pool},
    depot::{
        arena::slab::Vacancy,
        queue::{indexed::fifo::forward, ring},
    },
    mem::{self, slot},
};
use send::{flights, owners, pending};

use crate::network::datagram::{
    Delivery, Flight, Key, Native, RejectCause, Rejected, Route, Routed, Tag, group, packet, send,
    socket::Drain,
};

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

impl<ID: Identity, B: buffer::Residency + buffer::raw::Source> Sender<'_, ID, B, send::Sourced> {
    /// Queues bytes using the source and peer selected together during setup.
    pub fn queue(&mut self, data: B, source: source::Source) -> Result<(), Rejected<B>> {
        self.buffer(data, source.peer(), source.control())?;
        Ok(())
    }
}

impl<'d, ID: Identity> Sender<'d, ID, Routed<'d, ID::Path>, send::Routed<'d, ID>> {
    pub(in crate::network::datagram) fn try_receive<'turn>(
        &mut self,
        packet: Native<'turn, 'd, ID::Path>,
        addr: SocketAddr,
        control: Key<'d, ID>,
    ) -> Result<(), Rejected<Native<'turn, 'd, ID::Path>>> {
        use bounded::raw::Branch as _;

        let size = self.receive_slot;
        let entry = match self.pending.back(self.phase) {
            Ok(entry) => entry,
            Err(cause) => return Err(Rejected::new(packet, cause)),
        };
        let charge = match entry.charge(Some(size)) {
            Ok(charge) => charge,
            Err(cause) => return Err(Rejected::new(packet, cause)),
        };
        entry.push(
            packet.into_inner(packet::Dispatch(())).right(),
            addr,
            control,
            charge,
        );
        Ok(())
    }
}

impl<'d, ID, T, Q, R> Sender<'d, ID, Either<T, Either<Q, R>>>
where
    ID: Identity,
    T: buffer::raw::Source,
    Q: buffer::raw::Source,
    R: buffer::raw::Source,
{
    pub fn queue_slot(
        &mut self,
        slot: slot::Occupied<'_, (SocketAddr, Q), (), slot::Tagged>,
    ) -> Result<owners::Queued<'d, ID>, RejectCause>
    where
        Q: buffer::Residency,
    {
        use bounded::raw::Branch as _;

        let (entry, charge) = self.pending.admit(self.phase, &slot.get().1)?;
        let (addr, packet) = bounded::Value::try_take(slot).map_err(RejectCause::Transfer)?;
        Ok(entry.push(packet.left().right(), addr, None, charge))
    }

    pub fn queue_right(
        &mut self,
        packet: R,
        addr: SocketAddr,
    ) -> Result<owners::Queued<'d, ID>, Rejected<R>>
    where
        R: buffer::Residency,
    {
        use bounded::raw::Branch as _;

        let ((entry, charge), packet) = self.pending.admit_buffer(self.phase, packet)?;
        Ok(entry.push(packet.right().right(), addr, None, charge))
    }

    pub fn queue_front<A>(
        &mut self,
        front: ring::raw::Front<'_, (Payload<T>, A)>,
        addr: SocketAddr,
    ) -> Result<owners::Queued<'d, ID>, RejectCause>
    where
        T: buffer::Residency,
    {
        let (entry, charge) = self.pending.admit(self.phase, &front.get().0)?;
        let (payload, segment) = front.remove().0.left::<Either<Q, R>>().into_queue();
        Ok(entry.push(payload, addr, segment, charge))
    }
}

impl<'d, ID: Identity, B: buffer::raw::Source, M: send::Mode> Sender<'d, ID, B, M> {
    pub(in crate::network::datagram) fn new(
        pending: pending::Pending<'d, ID, B, M>,
        capacity: table::Capacity,
        bytes: NonZero<usize>,
        space: route::Space<'d, Tag<ID, Send>>,
        flights: flight::raw::Backing<'d, Tag<ID, Send>, Flight<'d, B, M>>,
        _: region::Seed<'d, (Route<ID>, ())>,
    ) -> Self {
        Self {
            pending,
            next: Some(Epoch::INITIAL),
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

    fn buffer<P>(
        &mut self,
        value: P,
        addr: SocketAddr,
        control: M::Queued,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        P: buffer::Residency + buffer::raw::Source + mem::raw::Convert<B>,
    {
        let ((entry, charge), value) = self.pending.admit_buffer(self.phase, value)?;
        Ok(entry.push(value.into_storage(), addr, control, charge))
    }

    pub fn queue_to<P>(
        &mut self,
        data: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        M: send::Segmented,
        P: buffer::Residency + buffer::raw::Source + mem::raw::Convert<B>,
    {
        self.buffer(data, *addr.borrow(), M::control(addr, None))
    }

    pub fn payload<P, T>(
        &mut self,
        value: P,
        addr: M::Address,
    ) -> Result<owners::Queued<'d, ID>, Rejected<P>>
    where
        M: send::Segmented,
        P: buffer::Residency + mem::raw::Convert<Payload<T>>,
        T: mem::raw::Convert<B>,
    {
        let address = *addr.borrow();
        let (entry, charge) = match self.pending.admit(self.phase, &value) {
            Ok(parts) => parts,
            Err(cause) => return Err(Rejected::new(value, cause)),
        };
        let value: Payload<T> = mem::raw::Convert::into(value);
        let (payload, segment) = value.into_queue::<B>();
        Ok(entry.push(payload, address, M::control(addr, segment), charge))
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
        proof: &'turn flight::Stopped<'_, 'd>,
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

    pub(in crate::network::datagram) fn send(
        &mut self,
        sockets: &impl Resolve<'d, M::Selector>,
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
            let error = result::SubmitError::from(Vacancy::NoIdentity);
            self.phase = send::Phase::Failed(error);
            return Err(error);
        };
        if self.live == self.capacity.count().raw() {
            return Ok(None);
        }
        self.next = epoch.checked_add(1);
        let _permit = credit.commit();
        region::Seed::scope(&mut (), |seed, ()| {
            let (seed, fields) = seed.split();
            let (place, vacancy) = match self.flights.place(seed) {
                Ok(grants) => grants,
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
            let target = self.space.bind(place.slot(), epoch).operation::<Send>();
            let native = match retained::Admission::try_new(&mut *driver) {
                Ok(native) => native,
                Err(error) if error.cause() == result::SubmitCause::Full => {
                    self.phase = send::Phase::Deferred;
                    return Ok(None);
                }
                Err(error) => {
                    self.phase = send::Phase::Failed(error);
                    return Err(error);
                }
            };
            let (queued, entry) = front.pop();
            let (payload, metadata) = entry.split();
            let (charge, control) = metadata.split();
            let (selector, control) = M::prepare(control.into_inner());
            let fd = sockets.socket(selector);
            let addr = socket::Inet::from(&payload.destination);
            let (first, second) = fields.split();
            let (data, tail, join) = vacancy.split(first);
            let (options, message, pair) = tail.split(second);
            let data = data.insert(payload.into_inner());
            let options = options.insert(control);
            let message = message.insert(flights::Message {
                _charge: charge.into_inner(),
                addr,
                iovs: MaybeUninit::uninit(),
                msg: MaybeUninit::uninit(),
            });
            let filled = join.insert(data, pair.insert(options, message));
            native.send_msg(fd, place, target, filled, flights::fill_message::<B, M>);
            self.live += 1;
            Ok(Some(send::Transfer {
                queued,
                flight: target,
            }))
        })
    }
}

pub(in crate::network::datagram) trait Resolve<'d, C> {
    fn socket(&self, selector: C) -> &handles::Datagram<'d>;
}

impl<'d> Resolve<'d, ()> for handles::Datagram<'d> {
    fn socket(&self, _: ()) -> &handles::Datagram<'d> {
        self
    }
}

impl<'d, ID: Identity> Resolve<'d, Key<'d, ID>>
    for forward::Store<group::Member<'d, ID>, (), Key<'d, ID>>
{
    fn socket(&self, key: Key<'d, ID>) -> &handles::Datagram<'d> {
        &self.resolve(key).fd
    }
}
