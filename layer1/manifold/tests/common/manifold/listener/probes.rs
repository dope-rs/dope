use std::marker::PhantomData;
use std::net::IpAddr;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{Borrowed, Outcome},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                handler::{Application, events, failures},
                native,
            },
            wire::{
                self, Identity, failure, open,
                receive::{self, mode},
                terminal,
            },
        },
    },
    dope_test::harness::signals::Gate,
    o3::{
        alloc,
        buffer::{bytes::TryRetain, resident, storage},
    },
    std::{cell::Cell, pin::Pin, rc::Rc},
};

pub struct Open;

pub struct Wire;

impl failure::Errors<failure::Open> for Wire {
    type Error<'d>
        = Open
    where
        Self: 'd;
}

pub struct Runtime(pub(crate) Cell<bool>);

impl<'w, 'd: 'w, ID: route::Identity + 'w> open::Runtime<'w, 'd, Wire, ID> for Runtime {
    fn try_open(&mut self) -> Result<Option<(Identity, ())>, open::Error<'w, Wire>> {
        if self.0.replace(false) {
            return Err(open::Error::from_cause(Open));
        }
        Ok(Some((Identity, ())))
    }
}

impl wire::Spec for Wire {
    type Connection<'d, ID: route::Identity + 'd> = Identity;
    type Storage<ID: route::Identity> = ();
    type Binding<'d, ID: route::Identity + 'd> = ();
    type Runtime<'w, 'd, ID: route::Identity + 'w>
        = Runtime
    where
        Self: 'w,
        'd: 'w;
    type SendStorage<'d> = ();
    type OpenFailure = failure::Possible;
    type TerminalFailure = failure::Never;

    type Bootstrap = Self;
    type Receive = receive::Transparent<mode::Disabled>;
}

pub struct Allocation<N> {
    pub(crate) reject: Rc<Cell<bool>>,
    pub(crate) open_failed: Gate,
    pub(crate) build_failed: Gate,
    pub(crate) built: Gate,
    pub(crate) accepted: Gate,
    pub(crate) closed: Gate,
    pub(crate) retired: Gate,
    _native: PhantomData<fn() -> N>,
}

impl<N> Allocation<N> {
    pub fn new(reject: bool) -> Self {
        Self {
            reject: Rc::new(Cell::new(reject)),
            open_failed: Gate::new(),
            build_failed: Gate::new(),
            built: Gate::new(),
            accepted: Gate::new(),
            closed: Gate::new(),
            retired: Gate::new(),
            _native: Default::default(),
        }
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy> failures::Policy<'w, 'd, Allocation<N>, ID>
    for Allocation<N>
{
    fn open_failed(app: Pin<&mut Self>, cause: failures::Open<'w, Wire>) {
        if let failures::Open::Wire(cause) = cause {
            let Open = cause.into_cause();
            app.open_failed.hit();
        }
    }

    fn wire_failed<'e>(
        _: Pin<&mut Self>,
        _: &mut Rc<Cell<bool>>,
        _: crate::common::Context<'e, 'w, 'd, ID, Self>,
        cause: terminal::Error<'w, Wire>,
    ) {
        cause.eliminate()
    }
}

impl<N> failures::Build<Allocation<N>> for alloc::Error {
    fn rejected(self, app: Pin<&mut Allocation<N>>) {
        assert_eq!(self, alloc::Error::Overflow);
        app.build_failed.hit();
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy> Application<'w, 'd, ID> for Allocation<N> {
    type Conn = Rc<Cell<bool>>;
    type Build = alloc::Error;
    type Wire = Wire;
    type Native = N;
    type WireFailure = Self;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        peer: Option<&IpAddr>,
        _: &(),
    ) -> Result<Self::Conn, Self::Build> {
        assert!(peer.is_none());
        self.built.hit();
        if self.reject.replace(false) {
            return Err(alloc::Error::Overflow);
        }
        Ok(Rc::clone(&self.reject))
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        self.accepted.hit();
        Outcome::CloseAfter
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut Self::Conn,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
    }
}

impl<'w, 'd: 'w, ID: route::Identity, N: native::Policy> events::Closing<'w, 'd, ID, Self>
    for Allocation<N>
{
    fn closing(self: Pin<&mut Self>, _: &mut Rc<Cell<bool>>, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing(_) => self.closed.hit(),
            events::End::Retired(_) => self.retired.hit(),
        }
    }
}
