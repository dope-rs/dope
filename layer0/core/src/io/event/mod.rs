use std::{marker::PhantomData, mem, ops, ptr, task::Poll};

use o3::mem::slot;

use crate::{
    Errno,
    driver::{
        receive,
        route::{self, kind},
    },
    io::{self, Event, Payload, recv::Lease, transfer},
};

#[cfg(target_os = "linux")]
use crate::{
    driver::{result::poll::fault::Fault, retained::flight},
    ring::cqe,
};

pub mod batch;
mod entry;

pub use entry::Entry;

pub mod file;
pub mod net;

use crate::io::event::{
    batch::{Flow, Item},
    file::{open, read, sync, write},
    net::{accept, connect, recv, send, socket, tuning},
};

pub(crate) const RECV_DATA: u8 = 1;

#[repr(u8)]
pub enum Kind<'d> {
    Accept(accept::Completion<'d>),
    RecvData(recv::Data<'d>) = RECV_DATA,
    RecvEof(recv::Completion<'d>),
    RecvCancelled(recv::Completion<'d>),
    RecvExhausted(recv::Completion<'d, route::Route, receive::Exhausted<'d>>),
    RecvStarved(recv::Completion<'d, route::Route, recv::Retryable>),
    RecvFailed(recv::Completion<'d, route::Route, Errno>),
    Send(Entry<'d, kind::Send, Result<transfer::Len, Errno>>),
    SendOwned(send::Owned<'d>),
    Socket(socket::Completion<'d>),
    Tuning(tuning::Completion<'d>),
    Connect(connect::Completion<'d>),
    Open(open::Completion<'d>),
    Write(write::Completion<'d>),
    Read(read::Completion<'d>),
    Sync(sync::Completion<'d>),
}

#[cfg(target_os = "linux")]
pub(crate) fn received<'event, 'd>(
    packet: &mut cqe::Envelope<'d>,
    flight: flight::Complete<'d>,
    proof: kind::Witness<kind::Recv>,
    len: transfer::Len,
    mut output: slot::raw::Vacant<'event, Event<'d>>,
) -> Result<slot::Occupied<'event, Event<'d>>, Fault> {
    use crate::driver::result::poll::fault::Violation;
    use o3::buffer::storage::provided::{self, fixed};

    let driver = flight.driver();
    let Some(buffer) = packet.buffer.take() else {
        let cause = if driver.owners().is_full() {
            Violation::Provided(fixed::Full {
                capacity: driver.owners().capacity(),
            })
        } else {
            Violation::Buffer
        };
        return Err(packet.reject_bound(flight, cause));
    };
    let flow = packet.parts.flow();
    let bid = (packet.parts.flags.0 >> 16) as u16;
    type Received<'d> = Payload<Entry<'d, kind::Recv, Item<Lease<'d>>>>;
    let raw = output.get_mut().as_mut_ptr().cast::<Received<'d>>();
    // SAFETY: Event is transparent over repr(u8) Kind; RecvData contains a
    // transparent Completion, repr(C) Entry and Item, and transparent Lease/Value.
    // This vacant final field is the exact Unique storage; no owner is live yet.
    let value = unsafe {
        (&raw mut (*raw).value.value.value)
            .cast::<mem::MaybeUninit<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>>()
    };
    let vacant = unsafe { slot::raw::Vacant::new(&mut *value) };
    // SAFETY: Envelope retained this original BID and its sole selected entry.
    // The native bounded outcome also proves Lease's signed-byte extent.
    match unsafe { buffer.publish(bid, len.into_raw(), vacant) } {
        Ok(value) => drop(value.into_uninit()),
        Err((buffer, _)) => {
            packet.buffer = Some(buffer);
            return Err(packet.reject_bound(
                flight,
                Violation::BufferLength {
                    actual: len,
                    capacity: driver.layout().buffer_len(),
                },
            ));
        }
    }
    let target = flight.bind(proof).settle(flow);
    // SAFETY: Unique is initialized and its destruction belongs to this final
    // Event. Install only the disjoint headers and the admitted RecvData tag.
    unsafe {
        (&raw mut (*raw).value.target).write(target);
        (&raw mut (*raw).value.value.flow).write(flow);
        (&raw mut (*raw).tag).write(RECV_DATA);
        Ok(output.assume_init())
    }
}

/// Owns a completion and its immutable route through dispatch.
#[must_use]
pub struct Dispatch<'event, 'd, S: route::Selection = route::Route> {
    event: slot::Occupied<'event, Event<'d>>,
    route: S,
}

#[must_use]
#[repr(C)]
pub struct Retained<'d, S: route::Selection> {
    event: io::Event<'d>,
    route: S,
}

#[repr(transparent)]
pub struct Member<'event, 'd, T, S: route::Selection = route::Route> {
    dispatch: Dispatch<'event, 'd, S>,
    value: PhantomData<fn() -> T>,
}

#[repr(u8)]
pub enum Selected<'event, 'd, S: route::Selection = route::Route> {
    Accept(Member<'event, 'd, accept::Completion<'d>, S>),
    RecvData(Member<'event, 'd, recv::Data<'d>, S>),
    RecvEof(Member<'event, 'd, recv::Completion<'d>, S>),
    RecvCancelled(Member<'event, 'd, recv::Completion<'d>, S>),
    RecvExhausted(
        Member<'event, 'd, recv::Completion<'d, route::Route, receive::Exhausted<'d>>, S>,
    ),
    RecvStarved(Member<'event, 'd, recv::Completion<'d, route::Route, recv::Retryable>, S>),
    RecvFailed(Member<'event, 'd, recv::Completion<'d, route::Route, Errno>, S>),
    Send(Member<'event, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, S>),
    SendOwned(Member<'event, 'd, send::Owned<'d>, S>),
    Socket(Member<'event, 'd, socket::Completion<'d>, S>),
    Tuning(Member<'event, 'd, tuning::Completion<'d>, S>),
    Connect(Member<'event, 'd, connect::Completion<'d>, S>),
    Open(Member<'event, 'd, open::Completion<'d>, S>),
    Write(Member<'event, 'd, write::Completion<'d>, S>),
    Read(Member<'event, 'd, read::Completion<'d>, S>),
    Sync(Member<'event, 'd, sync::Completion<'d>, S>),
}

impl<'event, 'd> Dispatch<'event, 'd> {
    pub fn new(event: slot::Occupied<'event, Event<'d>>) -> Self {
        Self {
            route: event.route(),
            event,
        }
    }

    pub const fn route(&self) -> route::Route {
        self.route
    }

    #[inline]
    pub fn scoped<S: route::Selection>(self) -> Result<Dispatch<'event, 'd, S>, Self> {
        if let Some(route) = S::select(self.route) {
            Ok(Dispatch {
                event: self.event,
                route,
            })
        } else {
            Err(self)
        }
    }
}

impl<'event, 'd, S: route::Selection> Dispatch<'event, 'd, S> {
    pub fn dispatch(self) -> Dispatch<'event, 'd> {
        Dispatch {
            event: self.event,
            route: self.route.into_route(),
        }
    }

    pub fn into_event(self) -> slot::Occupied<'event, Event<'d>> {
        self.event
    }

    pub fn retain(self) -> (Retained<'d, S>, slot::raw::Vacant<'event, io::Event<'d>>) {
        let (event, vacant) = self.event.take();
        (
            Retained {
                event,
                route: self.route,
            },
            vacant,
        )
    }

    pub fn select(self) -> Selected<'event, 'd, S> {
        match self.event.as_ref() {
            Kind::Accept(_) => Selected::Accept(Member::new(self)),
            Kind::RecvData(_) => Selected::RecvData(Member::new(self)),
            Kind::RecvEof(_) => Selected::RecvEof(Member::new(self)),
            Kind::RecvCancelled(_) => Selected::RecvCancelled(Member::new(self)),
            Kind::RecvExhausted(_) => Selected::RecvExhausted(Member::new(self)),
            Kind::RecvStarved(_) => Selected::RecvStarved(Member::new(self)),
            Kind::RecvFailed(_) => Selected::RecvFailed(Member::new(self)),
            Kind::Send(_) => Selected::Send(Member::new(self)),
            Kind::SendOwned(_) => Selected::SendOwned(Member::new(self)),
            Kind::Socket(_) => Selected::Socket(Member::new(self)),
            Kind::Tuning(_) => Selected::Tuning(Member::new(self)),
            Kind::Connect(_) => Selected::Connect(Member::new(self)),
            Kind::Open(_) => Selected::Open(Member::new(self)),
            Kind::Write(_) => Selected::Write(Member::new(self)),
            Kind::Read(_) => Selected::Read(Member::new(self)),
            Kind::Sync(_) => Selected::Sync(Member::new(self)),
        }
    }
}

impl<'d, S: route::Selection> Retained<'d, S> {
    pub fn dispatch<'event>(
        self,
        vacant: slot::raw::Vacant<'event, io::Event<'d>>,
    ) -> Dispatch<'event, 'd, S> {
        Dispatch {
            event: vacant.insert(self.event),
            route: self.route,
        }
    }
}

impl<'d, S: route::Selection> ops::Deref for Dispatch<'_, 'd, S> {
    type Target = io::Event<'d>;

    fn deref(&self) -> &Self::Target {
        &self.event
    }
}

impl<'event, 'd, T, S: route::Selection> Member<'event, 'd, T, S> {
    fn new(dispatch: Dispatch<'event, 'd, S>) -> Self {
        Self {
            dispatch,
            value: PhantomData,
        }
    }

    pub fn route(&self) -> route::Route {
        self.dispatch.route.into_route()
    }

    pub fn into_event(self) -> slot::Occupied<'event, Event<'d>> {
        self.dispatch.into_event()
    }

    pub fn dispatch(self) -> Dispatch<'event, 'd, S> {
        self.dispatch
    }
}

impl<'event, 'd, S: route::Selection, T>
    Member<'event, 'd, recv::Completion<'d, route::Route, T>, S>
{
    pub fn take_routed(
        self,
    ) -> (
        recv::Completion<'d, S, T>,
        slot::raw::Vacant<'event, io::Event<'d>>,
    ) {
        let scope = self.dispatch.route;
        let (done, vacant) = self.take();
        (done.in_scope(scope), vacant)
    }
}

impl<'event, 'd, S: route::Selection>
    Member<'event, 'd, Entry<'d, kind::Send, Result<transfer::Len, Errno>>, S>
{
    pub fn take_routed(
        self,
    ) -> (
        Entry<'d, kind::Send, Result<transfer::Len, Errno>, S>,
        slot::raw::Vacant<'event, io::Event<'d>>,
    ) {
        let scope = self.dispatch.route;
        let (done, vacant) = self.take();
        (done.in_scope(scope), vacant)
    }
}

impl<'event, 'd, S: route::Selection> Selected<'event, 'd, S> {
    pub fn into_event(self) -> slot::Occupied<'event, Event<'d>> {
        self.dispatch().into_event()
    }

    pub fn dispatch(self) -> Dispatch<'event, 'd, S> {
        match self {
            Self::Accept(member) => member.dispatch(),
            Self::RecvData(member) => member.dispatch(),
            Self::RecvEof(member) | Self::RecvCancelled(member) => member.dispatch(),
            Self::RecvExhausted(member) => member.dispatch(),
            Self::RecvStarved(member) => member.dispatch(),
            Self::RecvFailed(member) => member.dispatch(),
            Self::Send(member) => member.dispatch(),
            Self::SendOwned(member) => member.dispatch(),
            Self::Socket(member) => member.dispatch(),
            Self::Tuning(member) => member.dispatch(),
            Self::Connect(member) => member.dispatch(),
            Self::Open(member) => member.dispatch(),
            Self::Write(member) => member.dispatch(),
            Self::Read(member) => member.dispatch(),
            Self::Sync(member) => member.dispatch(),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Dispatch<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Selected<'static, 'static>>() == 3 * mem::size_of::<usize>());
};

impl<'event, 'd, T, S: route::Selection> Member<'event, 'd, T, S> {
    pub fn get(&self) -> &T {
        let payload = ptr::from_ref::<io::Event<'d>>(&self.dispatch.event).cast::<Payload<T>>();
        // SAFETY: private selection fixes T to this live repr(u8) variant;
        // the immutable Member borrow retains its destruction authority.
        unsafe { &(*payload).value }
    }

    pub fn into_slot(self) -> slot::Occupied<'event, T> {
        let mut vacant = self.dispatch.event.into_uninit();
        let payload = vacant.get_mut().as_mut_ptr().cast::<Payload<T>>();
        // SAFETY: selection proves this complete repr(u8) payload. Consuming
        // Event's destruction authority transfers it to this initialized field.
        let value = unsafe { &raw mut (*payload).value };
        drop(vacant);
        unsafe { slot::raw::Vacant::new(&mut *value.cast::<mem::MaybeUninit<T>>()).assume_init() }
    }

    pub fn take(self) -> (T, slot::raw::Vacant<'event, io::Event<'d>>) {
        let mut vacant = self.dispatch.event.into_uninit();
        let payload = vacant.get_mut().as_mut_ptr().cast::<Payload<T>>();
        // SAFETY: selection proves this complete payload of the repr(u8) variant.
        // The fresh pointer is read once; the vacant owner cannot drop Event.
        let value = unsafe { (&raw const (*payload).value).read() };
        (value, vacant)
    }
}

impl<'event, 'd, S: route::Selection> Member<'event, 'd, recv::Data<'d>, S> {
    pub fn consume(
        self,
    ) -> (
        route::Erased<'d, kind::Recv, S>,
        Flow,
        slot::Occupied<'event, Lease<'d>>,
    ) {
        let target = self.get().token().in_scope(self.dispatch.route);
        let flow = self.get().flow();
        let mut source = self.dispatch.event.into_uninit();
        type Data<'d> = Payload<Entry<'d, kind::Recv, Item<Lease<'d>>>>;
        let pointer = source.get_mut().as_mut_ptr().cast::<Data<'d>>();
        // SAFETY: selection fixes this initialized RecvData field. Its copied
        // metadata has no Drop; only this Lease retains destruction authority.
        let value = unsafe { &raw mut (*pointer).value.value.value };
        drop(source);
        let lease = unsafe {
            slot::raw::Vacant::new(&mut *value.cast::<mem::MaybeUninit<Lease<'d>>>()).assume_init()
        };
        (target, flow, lease)
    }
}

impl<'event, 'd, S: route::Selection>
    Member<'event, 'd, recv::Completion<'d, route::Route, receive::Exhausted<'d>>, S>
{
    pub fn register(
        self,
        register: receive::Registration<'d>,
    ) -> Result<Poll<receive::Attempt<'d>>, (Self, receive::Stale)> {
        let Dispatch { event, route } = self.dispatch;
        let mut vacant = event.into_uninit();
        type Exhausted<'d> = Payload<Entry<'d, kind::Recv, Item<receive::Exhausted<'d>>>>;
        let payload = vacant.get_mut().as_mut_ptr().cast::<Exhausted<'d>>();
        // SAFETY: selection fixes this initialized field. Vacant has disarmed
        // Event's Drop, so the proof moves exactly once into Registration.
        let field = unsafe { &raw mut (*payload).value.value.value };
        let proof = unsafe { field.read() };
        match register.exhausted(proof) {
            Ok(attempt) => Ok(attempt),
            Err((proof, cause)) => {
                // SAFETY: rejection returned the same affine proof. Restoring
                // that field makes the unchanged Event fully initialized again.
                unsafe { field.write(proof) };
                let event = unsafe { vacant.assume_init() };
                Err((Self::new(Dispatch { event, route }), cause))
            }
        }
    }
}
