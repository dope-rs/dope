use std::{mem, ops, os::fd::OwnedFd};

use o3::{
    buffer::{bytes::bounded::Value, storage::provided},
    mem::slot,
};

use crate::{
    Errno,
    driver::{receive, retained::flight::Complete, route},
    io::{fd::handles, transfer},
};

use dope_sys::io::reactor::event::{self, Connect, Entry, Item, Kind, Retryable, kind};

pub mod net;
mod sealed;
pub use sealed::member::Member;

use crate::io::event::net::{Owned, accept, socket};

type Output<'d> = event::raw::Completion<'d, Complete<'d>>;
type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;
type Arm<'event, 'd, K, V, S> = Member<'event, 'd, Entry<Complete<'d>, K, V>, S>;

#[must_use]
pub struct Dispatch<'event, 'd, S: route::Selection = route::Route> {
    event: slot::Occupied<'event, Output<'d>>,
    route: S,
}

#[must_use]
#[repr(C)]
pub struct Retained<'d, S: route::Selection> {
    event: Output<'d>,
    route: S,
}

#[repr(u8)]
pub enum Selected<'event, 'd, S: route::Selection = route::Route> {
    Accept(
        Arm<'event, 'd, kind::Accept, Item<Result<handles::Descriptor<'d>, accept::Failure>>, S>,
    ),
    RecvData(Arm<'event, 'd, kind::Recv, Item<Received<'d>>, S>),
    RecvEof(Arm<'event, 'd, kind::Recv, Item<()>, S>),
    RecvCancelled(Arm<'event, 'd, kind::Recv, Item<()>, S>),
    RecvExhausted(Arm<'event, 'd, kind::Recv, Item<receive::Exhausted<'d>>, S>),
    RecvStarved(Arm<'event, 'd, kind::Recv, Item<Retryable>, S>),
    RecvFailed(Arm<'event, 'd, kind::Recv, Item<Errno>, S>),
    Send(Arm<'event, 'd, kind::Send, Result<transfer::Len, Errno>, S>),
    SendOwned(Member<'event, 'd, Owned<'d>, S>),
    Socket(Arm<'event, 'd, kind::Socket, Result<handles::CreatedSlot<'d>, socket::Failure>, S>),
    Tuning(Arm<'event, 'd, kind::Tuning, Result<u32, Errno>, S>),
    Connect(Arm<'event, 'd, kind::Connect, Result<(), Connect>, S>),
    Open(Arm<'event, 'd, kind::Open, Result<OwnedFd, Errno>, S>),
    Write(Arm<'event, 'd, kind::Write, Result<transfer::Len, Errno>, S>),
    Read(Arm<'event, 'd, kind::Read, Result<transfer::Len, Errno>, S>),
    Sync(Arm<'event, 'd, kind::Sync, Result<(), Errno>, S>),
}

fn route(event: &Output<'_>) -> route::Route {
    match event.as_ref() {
        Kind::Accept(done) => done.token().route(),
        Kind::RecvData(done) => done.token().route(),
        Kind::RecvEof(done) | Kind::RecvCancelled(done) => done.token().route(),
        Kind::RecvExhausted(done) => done.token().route(),
        Kind::RecvStarved(done) => done.token().route(),
        Kind::RecvFailed(done) => done.token().route(),
        Kind::Send(done) => done.token().route(),
        Kind::SendOwned(done) => done.token().route(),
        Kind::Socket(done) => done.token().route(),
        Kind::Tuning(done) => done.token().route(),
        Kind::Connect(done) => done.token().route(),
        Kind::Open(done) => done.token().route(),
        Kind::Write(done) => done.token().route(),
        Kind::Read(done) => done.token().route(),
        Kind::Sync(done) => done.token().route(),
    }
}

impl<'event, 'd> Dispatch<'event, 'd> {
    pub fn new(event: slot::Occupied<'event, Output<'d>>) -> Self {
        Self {
            route: route(&event),
            event,
        }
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

    pub fn into_event(self) -> slot::Occupied<'event, Output<'d>> {
        self.event
    }

    pub fn retain(self) -> (Retained<'d, S>, slot::raw::Vacant<'event, Output<'d>>) {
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
        vacant: slot::raw::Vacant<'event, Output<'d>>,
    ) -> Dispatch<'event, 'd, S> {
        Dispatch {
            event: vacant.insert(self.event),
            route: self.route,
        }
    }
}

impl<'d, S: route::Selection> ops::Deref for Dispatch<'_, 'd, S> {
    type Target = Output<'d>;

    fn deref(&self) -> &Self::Target {
        &self.event
    }
}

impl<'event, 'd, S: route::Selection> Selected<'event, 'd, S> {
    pub fn into_event(self) -> slot::Occupied<'event, Output<'d>> {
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
    assert!(mem::size_of::<Option<Output<'static>>>() == mem::size_of::<Output<'static>>());
    assert!(mem::align_of::<Option<Output<'static>>>() == mem::align_of::<Output<'static>>());
    assert!(mem::size_of::<Dispatch<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Selected<'static, 'static>>() == 3 * mem::size_of::<usize>());
};
