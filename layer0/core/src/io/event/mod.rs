use std::{marker::PhantomData, mem, ops, os::fd::OwnedFd, ptr, task::Poll};

use o3::{
    buffer::{bytes::bounded::Value, storage::provided},
    mem::slot,
};

use crate::{
    Errno,
    driver::{
        receive,
        retained::flight::Complete,
        route::{self, kind::Class},
    },
    io::{fd::handles, transfer},
};

use dope_sys::io::reactor::{
    complete::flags::Flow,
    event::{self, Connect, Entry, Item, Kind, Retryable, kind},
};

pub mod net;

use crate::io::event::net::{Owned, accept, socket};

type Output<'d> = event::raw::Completion<'d, Complete<'d>>;
type Received<'d> = Value<provided::raw::Slice<&'d mut [u8], provided::raw::Owner<'d, ()>>>;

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

#[repr(transparent)]
pub struct Member<'event, 'd, T, S: route::Selection = route::Route> {
    dispatch: Dispatch<'event, 'd, S>,
    value: PhantomData<fn() -> T>,
}

#[repr(u8)]
pub enum Selected<'event, 'd, S: route::Selection = route::Route> {
    Accept(
        Member<
            'event,
            'd,
            Entry<
                Complete<'d>,
                kind::Accept,
                Item<Result<handles::Descriptor<'d>, accept::Failure>>,
            >,
            S,
        >,
    ),
    RecvData(Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<Received<'d>>>, S>),
    RecvEof(Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<()>>, S>),
    RecvCancelled(Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<()>>, S>),
    RecvExhausted(
        Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<receive::Exhausted<'d>>>, S>,
    ),
    RecvStarved(Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<Retryable>>, S>),
    RecvFailed(Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<Errno>>, S>),
    Send(Member<'event, 'd, Entry<Complete<'d>, kind::Send, Result<transfer::Len, Errno>>, S>),
    SendOwned(Member<'event, 'd, Owned<'d>, S>),
    Socket(
        Member<
            'event,
            'd,
            Entry<Complete<'d>, kind::Socket, Result<handles::CreatedSlot<'d>, socket::Failure>>,
            S,
        >,
    ),
    Tuning(Member<'event, 'd, Entry<Complete<'d>, kind::Tuning, Result<u32, Errno>>, S>),
    Connect(Member<'event, 'd, Entry<Complete<'d>, kind::Connect, Result<(), Connect>>, S>),
    Open(Member<'event, 'd, Entry<Complete<'d>, kind::Open, Result<OwnedFd, Errno>>, S>),
    Write(Member<'event, 'd, Entry<Complete<'d>, kind::Write, Result<transfer::Len, Errno>>, S>),
    Read(Member<'event, 'd, Entry<Complete<'d>, kind::Read, Result<transfer::Len, Errno>>, S>),
    Sync(Member<'event, 'd, Entry<Complete<'d>, kind::Sync, Result<(), Errno>>, S>),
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

    pub fn into_event(self) -> slot::Occupied<'event, Output<'d>> {
        self.dispatch.into_event()
    }

    pub fn dispatch(self) -> Dispatch<'event, 'd, S> {
        self.dispatch
    }
}

impl<'event, 'd, S: route::Selection>
    Member<'event, 'd, Entry<Complete<'d>, kind::Send, Result<transfer::Len, Errno>>, S>
{
    pub fn take_routed(
        self,
    ) -> (
        (
            route::Erased<'d, kind::Send, S>,
            Result<transfer::Len, Errno>,
        ),
        slot::raw::Vacant<'event, Output<'d>>,
    ) {
        let scope = self.dispatch.route;
        let (done, vacant) = self.take();
        let (target, result) = done.into_parts();
        ((target.with_marker(scope), result), vacant)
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

impl<'event, 'd, S: route::Selection>
    Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<Received<'d>>>, S>
{
    pub fn consume(
        self,
    ) -> (
        route::Erased<'d, kind::Recv, S>,
        Flow,
        slot::Occupied<'event, Received<'d>>,
    ) {
        let scope = self.dispatch.route;
        let (target, flow, value) =
            Entry::<Complete<'d>, kind::Recv, Item<Received<'d>>>::consume(self.into_slot());
        (target.with_marker(scope), flow, value)
    }
}

const _: () = {
    assert!(mem::size_of::<Dispatch<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::size_of::<Selected<'static, 'static>>() == 3 * mem::size_of::<usize>());
};

#[repr(C)]
struct Payload<T> {
    tag: u8,
    value: T,
}

impl<'event, 'd, T, S: route::Selection> Member<'event, 'd, T, S> {
    pub fn get(&self) -> &T {
        let payload = ptr::from_ref::<Output<'d>>(&self.dispatch.event).cast::<Payload<T>>();
        // SAFETY: private selection fixes T to this live repr(u8) variant.
        unsafe { &(*payload).value }
    }

    pub fn into_slot(self) -> slot::Occupied<'event, T> {
        let mut vacant = self.dispatch.event.into_uninit();
        let payload = vacant.get_mut().as_mut_ptr().cast::<Payload<T>>();
        // SAFETY: selection proves this complete initialized payload.
        let value = unsafe { &raw mut (*payload).value };
        drop(vacant);
        unsafe { slot::raw::Vacant::new(&mut *value.cast::<mem::MaybeUninit<T>>()).assume_init() }
    }

    pub fn take(self) -> (T, slot::raw::Vacant<'event, Output<'d>>) {
        let mut vacant = self.dispatch.event.into_uninit();
        let payload = vacant.get_mut().as_mut_ptr().cast::<Payload<T>>();
        // SAFETY: selection proves the payload; the vacant owner cannot drop it.
        let value = unsafe { (&raw const (*payload).value).read() };
        (value, vacant)
    }
}

impl<'event, 'd, S: route::Selection>
    Member<'event, 'd, Entry<Complete<'d>, kind::Recv, Item<receive::Exhausted<'d>>>, S>
{
    pub fn register(
        self,
        register: receive::Registration<'d>,
    ) -> Result<Poll<receive::Attempt<'d>>, (Self, receive::Stale)> {
        let Dispatch { event, route } = self.dispatch;
        let mut vacant = event.into_uninit();
        type Exhausted<'d> = Payload<Entry<Complete<'d>, kind::Recv, Item<receive::Exhausted<'d>>>>;
        let payload = vacant.get_mut().as_mut_ptr().cast::<Exhausted<'d>>();
        // SAFETY: selection proves the initialized Entry; Event's Drop is disarmed.
        let entry = unsafe { &raw mut (*payload).value };
        let entry = unsafe {
            slot::raw::Vacant::new(&mut *entry.cast::<mem::MaybeUninit<
                Entry<Complete<'d>, kind::Recv, Item<receive::Exhausted<'d>>>,
            >>()).assume_init()
        };
        let (_, _, proof) =
            Entry::<Complete<'d>, kind::Recv, Item<receive::Exhausted<'d>>>::consume(entry);
        let (proof, field) = proof.take();
        match register.exhausted(proof) {
            Ok(attempt) => Ok(attempt),
            Err((proof, cause)) => {
                drop(field.insert(proof).into_uninit());
                // SAFETY: the only moved field is initialized again; headers are unchanged.
                let event = unsafe { vacant.assume_init() };
                Err((Self::new(Dispatch { event, route }), cause))
            }
        }
    }
}

impl<'event, 'd, ID: route::Identity> Member<'event, 'd, Owned<'d>, PhantomData<ID>> {
    pub fn operation(&self) -> route::Operation<'d, <ID as route::Materialize<kind::Send>>::With> {
        let owned = self.get();
        let target = owned.token();
        route::Operation::new(
            route::Token::from_flight(
                target.epoch(),
                target.slot(),
                <kind::Send as Class>::CODE,
                ID::ROUTE,
            ),
            route::Brand::new(owned.driver),
        )
    }
}
