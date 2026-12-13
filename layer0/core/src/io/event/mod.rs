use std::{mem, num::NonZero, ops, os::fd::OwnedFd};

use o3::mem::slot;

use crate::{
    Errno,
    driver::{
        self, receive,
        retained::flight::{self, Complete},
        route,
    },
    io::{
        Received,
        fd::{access::Access, handles},
        transfer,
    },
    ring::sealed::packet::connected,
};

use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{Connect, kind},
};

pub mod net;
mod sealed;
pub use sealed::{entry::Entry, member::Member};

use crate::io::event::net::{Owned, accept, socket};

type Accepted<'d> = Entry<'d, kind::Accept, Item<Result<handles::Descriptor<'d>, accept::Failure>>>;
type Created<'d> = Entry<'d, kind::Socket, Result<handles::CreatedSlot<'d>, socket::Failure>>;
type AcceptedFd<'d> = Entry<'d, kind::AcceptFd, Item<Result<OwnedFd, Errno>>>;
type Connected<'d> = Entry<'d, kind::Connect, Result<(), Connect>>;
type Recv<'d, T> = Entry<'d, kind::Recv, Item<T>>;
type Data<'d> = Recv<'d, Received<'d>>;
type Outcome<'d, K, V> = Entry<'d, K, Result<V, Errno>>;

#[must_use]
pub struct Dispatch<'event, 'd, S: route::Selection = route::Route> {
    event: slot::Occupied<'event, Kind<'d>>,
    route: S,
}

#[must_use]
#[repr(C)]
pub struct Retained<'d, S: route::Selection = route::Route> {
    event: Kind<'d>,
    route: S,
}

#[repr(u8)]
pub enum Selected<'event, 'd, S: route::Selection = route::Route> {
    Accept(Member<'event, 'd, Accepted<'d>, S>),
    RecvData(Member<'event, 'd, Data<'d>, S>),
    RecvEof(Member<'event, 'd, Recv<'d, Stop<true>>, S>),
    RecvCancelled(Member<'event, 'd, Recv<'d, Stop<false>>, S>),
    RecvExhausted(Member<'event, 'd, Recv<'d, receive::Exhausted<'d>>, S>),
    RecvStarved(Member<'event, 'd, Recv<'d, Retryable>, S>),
    RecvFailed(Member<'event, 'd, Recv<'d, Errno>, S>),
    Send(Member<'event, 'd, Outcome<'d, kind::Send, transfer::Len>, S>),
    SendOwned(Member<'event, 'd, Owned<'d>, S>),
    Socket(Member<'event, 'd, Created<'d>, S>),
    Tuning(Member<'event, 'd, Outcome<'d, kind::Tuning, u32>, S>),
    Connect(Member<'event, 'd, Connected<'d>, S>),
    Open(Member<'event, 'd, Outcome<'d, kind::Open, OwnedFd>, S>),
    Write(Member<'event, 'd, Outcome<'d, kind::Write, transfer::Len>, S>),
    Read(Member<'event, 'd, Outcome<'d, kind::Read, transfer::Len>, S>),
    Sync(Member<'event, 'd, Outcome<'d, kind::Sync, ()>, S>),
    Poll(Member<'event, 'd, Outcome<'d, kind::Poll, NonZero<u32>>, S>),
    AcceptFd(Member<'event, 'd, AcceptedFd<'d>, S>),
}

impl<'event, 'd> Dispatch<'event, 'd> {
    pub(crate) fn new(event: slot::Occupied<'event, Kind<'d>>, route: route::Route) -> Self {
        Self { route, event }
    }

    pub(crate) fn tuned(
        flight: Complete<'d>,
        state: crate::Occupied<'_>,
        outcome: Result<u32, Errno>,
        output: slot::Vacant<'event, Kind<'d>>,
    ) -> Result<Self, (flight::Echo, kind::Native)> {
        let (observed, route) = flight.routing();
        let event = match observed.into() {
            kind::Shape::Connect(proof) => {
                let value = connected(state, outcome);
                let entry = Entry::new(flight, proof, Flow::Last);
                output.insert(Kind::Connect(entry.with_value(value)))
            }
            kind::Shape::Tuning(proof) => {
                state.clear();
                let entry = Entry::new(flight, proof, Flow::Last);
                output.insert(Kind::Tuning(entry.with_value(outcome)))
            }
            _ => {
                state.clear();
                return Err((flight.end(Flow::Last), observed));
            }
        };
        Ok(Self { route, event })
    }

    pub const fn route(&self) -> route::Route {
        self.route
    }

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

    pub fn select(self) -> Selected<'event, 'd, S> {
        let (event, slot) = self.event.take();
        let route = self.route;
        match event {
            Kind::Accept(v) => Selected::Accept(Member::new(v, slot, route)),
            Kind::AcceptFd(v) => Selected::AcceptFd(Member::new(v, slot, route)),
            Kind::Poll(v) => Selected::Poll(Member::new(v, slot, route)),
            Kind::RecvData(v) => Selected::RecvData(Member::new(v, slot, route)),
            Kind::RecvEof(v) => Selected::RecvEof(Member::new(v, slot, route)),
            Kind::RecvCancelled(v) => Selected::RecvCancelled(Member::new(v, slot, route)),
            Kind::RecvExhausted(v) => Selected::RecvExhausted(Member::new(v, slot, route)),
            Kind::RecvStarved(v) => Selected::RecvStarved(Member::new(v, slot, route)),
            Kind::RecvFailed(v) => Selected::RecvFailed(Member::new(v, slot, route)),
            Kind::Send(v) => Selected::Send(Member::new(v, slot, route)),
            Kind::SendOwned(v) => Selected::SendOwned(Member::new(v, slot, route)),
            Kind::Socket(v) => Selected::Socket(Member::new(v, slot, route)),
            Kind::Tuning(v) => Selected::Tuning(Member::new(v, slot, route)),
            Kind::Connect(v) => Selected::Connect(Member::new(v, slot, route)),
            Kind::Open(v) => Selected::Open(Member::new(v, slot, route)),
            Kind::Write(v) => Selected::Write(Member::new(v, slot, route)),
            Kind::Read(v) => Selected::Read(Member::new(v, slot, route)),
            Kind::Sync(v) => Selected::Sync(Member::new(v, slot, route)),
        }
    }

    pub fn into_event(self) -> slot::Occupied<'event, Kind<'d>> {
        self.event
    }

    pub fn retain(self) -> (Retained<'d, S>, slot::Vacant<'event, Kind<'d>>) {
        let (event, vacant) = self.event.take();
        (
            Retained {
                event,
                route: self.route,
            },
            vacant,
        )
    }
}

impl<'d, S: route::Selection> Retained<'d, S> {
    pub fn dispatch<'event>(
        self,
        vacant: slot::Vacant<'event, Kind<'d>>,
    ) -> Dispatch<'event, 'd, S> {
        Dispatch {
            event: vacant.insert(self.event),
            route: self.route,
        }
    }
}

impl<'d, S: route::Selection> ops::Deref for Dispatch<'_, 'd, S> {
    type Target = Kind<'d>;

    fn deref(&self) -> &Self::Target {
        &self.event
    }
}

impl<'event, 'd, S: route::Selection> Selected<'event, 'd, S> {
    pub fn into_event(self) -> slot::Occupied<'event, Kind<'d>> {
        self.dispatch().into_event()
    }

    pub fn dispatch(self) -> Dispatch<'event, 'd, S> {
        match self {
            Self::Accept(member) => member.dispatch(),
            Self::AcceptFd(member) => member.dispatch(),
            Self::Poll(member) => member.dispatch(),
            Self::RecvData(member) => member.dispatch(),
            Self::RecvEof(member) => member.dispatch(),
            Self::RecvCancelled(member) => member.dispatch(),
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
    assert!(mem::size_of::<Stop<false>>() == 0);
    assert!(mem::size_of::<Option<Kind<'static>>>() == mem::size_of::<Kind<'static>>());
    assert!(mem::align_of::<Option<Kind<'static>>>() == mem::align_of::<Kind<'static>>());
    assert!(mem::size_of::<Dispatch<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Selected<'static, 'static>>() == 3 * mem::size_of::<usize>());
};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Stop<const EOF: bool>;

impl<const EOF: bool> Stop<EOF> {
    pub const RESULT: Result<transfer::Len, Errno> = if EOF {
        Ok(transfer::Len::ZERO)
    } else {
        Err(Errno::CANCELED)
    };
}

#[repr(C)]
pub struct Item<V> {
    flow: Flow,
    value: V,
}

impl<V> Item<V> {
    pub const fn new(flow: Flow, value: V) -> Self {
        Self { flow, value }
    }

    pub fn into_parts(self) -> (Flow, V) {
        (self.flow, self.value)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Retryable(Errno);

impl From<Retryable> for Errno {
    fn from(error: Retryable) -> Self {
        error.0
    }
}

#[repr(u8)]
pub enum Kind<'d> {
    Accept(Accepted<'d>),
    RecvData(Data<'d>),
    RecvEof(Recv<'d, Stop<true>>),
    RecvCancelled(Recv<'d, Stop<false>>),
    RecvExhausted(Recv<'d, receive::Exhausted<'d>>),
    RecvStarved(Recv<'d, Retryable>),
    RecvFailed(Recv<'d, Errno>),
    Send(Outcome<'d, kind::Send, transfer::Len>),
    SendOwned(Owned<'d>),
    Socket(Created<'d>),
    Tuning(Outcome<'d, kind::Tuning, u32>),
    Connect(Connected<'d>),
    Open(Outcome<'d, kind::Open, OwnedFd>),
    Write(Outcome<'d, kind::Write, transfer::Len>),
    Read(Outcome<'d, kind::Read, transfer::Len>),
    Sync(Outcome<'d, kind::Sync, ()>),
    Poll(Outcome<'d, kind::Poll, NonZero<u32>>),
    AcceptFd(AcceptedFd<'d>),
}

impl<'d> Kind<'d> {
    pub(crate) fn accepted<'event>(
        flight: Complete<'d>,
        proof: kind::Witness<kind::Accept>,
        flow: Flow,
        result: Result<handles::Accepted, accept::Failure>,
        drain: &Access<'d>,
        output: slot::Vacant<'event, Self>,
    ) -> slot::Occupied<'event, Self> {
        let entry = Entry::new(flight, proof, flow);
        let value = match result {
            Ok(accepted) => drain.accepted(accepted),
            Err(error) => Err(error),
        };
        output.insert(Kind::Accept(entry.with_value(Item::new(flow, value))))
    }

    pub(crate) fn control<'event>(
        flight: Complete<'d>,
        proof: kind::Witness<kind::Recv>,
        flow: Flow,
        outcome: Result<(), Errno>,
        driver: &driver::Reference<'d>,
        output: slot::Vacant<'event, Self>,
    ) -> slot::Occupied<'event, Self> {
        let entry = Entry::new(flight, proof, flow);
        match outcome {
            Ok(()) => output.insert(Kind::RecvEof(entry.with_value(Item::new(flow, Stop)))),
            Err(error) if error == Errno::NO_BUFFER_SPACE => {
                if flow == Flow::Last
                    && let Some(empty) = receive::Exhausted::try_new(*driver)
                {
                    output.insert(Kind::RecvExhausted(
                        entry.with_value(Item::new(flow, empty)),
                    ))
                } else {
                    let item = Item::new(flow, Retryable(error));
                    output.insert(Kind::RecvStarved(entry.with_value(item)))
                }
            }
            Err(error) if error == Errno::CANCELED => {
                output.insert(Kind::RecvCancelled(entry.with_value(Item::new(flow, Stop))))
            }
            Err(error) if error.is_intr() || error.is_block() => {
                let item = Item::new(flow, Retryable(error));
                output.insert(Kind::RecvStarved(entry.with_value(item)))
            }
            Err(error) => output.insert(Kind::RecvFailed(entry.with_value(Item::new(flow, error)))),
        }
    }
}

impl<'d> From<Accepted<'d>> for Kind<'d> {
    fn from(value: Accepted<'d>) -> Self {
        Self::Accept(value)
    }
}

impl<'d> From<Data<'d>> for Kind<'d> {
    fn from(value: Data<'d>) -> Self {
        Self::RecvData(value)
    }
}

impl<'d> From<Recv<'d, Stop<true>>> for Kind<'d> {
    fn from(value: Recv<'d, Stop<true>>) -> Self {
        Self::RecvEof(value)
    }
}

impl<'d> From<Recv<'d, Stop<false>>> for Kind<'d> {
    fn from(value: Recv<'d, Stop<false>>) -> Self {
        Self::RecvCancelled(value)
    }
}

impl<'d> From<Recv<'d, receive::Exhausted<'d>>> for Kind<'d> {
    fn from(value: Recv<'d, receive::Exhausted<'d>>) -> Self {
        Self::RecvExhausted(value)
    }
}

impl<'d> From<Recv<'d, Retryable>> for Kind<'d> {
    fn from(value: Recv<'d, Retryable>) -> Self {
        Self::RecvStarved(value)
    }
}

impl<'d> From<Recv<'d, Errno>> for Kind<'d> {
    fn from(value: Recv<'d, Errno>) -> Self {
        Self::RecvFailed(value)
    }
}

impl<'d> From<Outcome<'d, kind::Send, transfer::Len>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Send, transfer::Len>) -> Self {
        Self::Send(value)
    }
}

impl<'d> From<Owned<'d>> for Kind<'d> {
    fn from(value: Owned<'d>) -> Self {
        Self::SendOwned(value)
    }
}

impl<'d> From<Created<'d>> for Kind<'d> {
    fn from(value: Created<'d>) -> Self {
        Self::Socket(value)
    }
}

impl<'d> From<Outcome<'d, kind::Tuning, u32>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Tuning, u32>) -> Self {
        Self::Tuning(value)
    }
}

impl<'d> From<Connected<'d>> for Kind<'d> {
    fn from(value: Connected<'d>) -> Self {
        Self::Connect(value)
    }
}

impl<'d> From<Outcome<'d, kind::Open, OwnedFd>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Open, OwnedFd>) -> Self {
        Self::Open(value)
    }
}

impl<'d> From<Outcome<'d, kind::Write, transfer::Len>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Write, transfer::Len>) -> Self {
        Self::Write(value)
    }
}

impl<'d> From<Outcome<'d, kind::Read, transfer::Len>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Read, transfer::Len>) -> Self {
        Self::Read(value)
    }
}

impl<'d> From<Outcome<'d, kind::Sync, ()>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Sync, ()>) -> Self {
        Self::Sync(value)
    }
}

impl<'d> From<Outcome<'d, kind::Poll, NonZero<u32>>> for Kind<'d> {
    fn from(value: Outcome<'d, kind::Poll, NonZero<u32>>) -> Self {
        Self::Poll(value)
    }
}

impl<'d> From<AcceptedFd<'d>> for Kind<'d> {
    fn from(value: AcceptedFd<'d>) -> Self {
        Self::AcceptFd(value)
    }
}
