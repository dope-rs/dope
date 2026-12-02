use o3::buffer::storage;
use dope_manifold::network::connection::egress::exec::Fallible;
use std::{cell::Cell, convert, pin::Pin, rc::Rc};

use dope_core::{
    driver::{self, route},
    random::Seed,
};
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive::mode;
use dope_manifold::network::wire::{Identity, failure, open, receive, send, terminal};
use dope_manifold::{
    app::receive::{Borrowed, Outcome},
    network::listener::{
        conn,
        handler::{Application, failures},
    },
};
use dope_test::harness::{observe::Trace, signals::Gate};
use o3::alloc;
use o3::buffer::bytes::TryRetain;
use o3::buffer::resident;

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
    type Reclaim = send::reclaim::OnComplete;
}

pub struct Opening {
    pub(crate) accepted: Rc<Cell<u32>>,
    pub(crate) gate: Gate,
    pub(crate) failed: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> failures::Policy<'w, 'd, Opening, ID> for Opening {
    fn open_failed(app: Pin<&mut Self>, cause: open::Error<'w, Wire>) {
        let Open = cause.into_cause();
        app.get_mut().failed.hit();
    }

    fn wire_failed<'e>(
        _: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'e, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        cause: terminal::Error<'w, Wire>,
    ) {
        cause.eliminate()
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Opening {
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Self;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> Outcome {
        let this = self.get_mut();
        this.accepted.set(this.accepted.get() + 1);
        this.gate.hit();
        Outcome::CloseAfter
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
    }
}

pub struct Allocation {
    pub(crate) reject: Cell<bool>,
    pub(crate) accepted: Rc<Cell<u32>>,
    pub(crate) gate: Gate,
    pub(crate) failed: Gate,
    pub(crate) closed: Gate,
    pub(crate) causes: Rc<Trace<alloc::Error, 1>>,
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Allocation {
    type Conn = ();
    type Build = alloc::Error;
    type Wire = Identity;
    type WireFailure = failures::Close;
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        if self.reject.replace(false) {
            return Err(alloc::Error::Overflow);
        }
        Ok(())
    }

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        self.causes.record(cause);
        self.failed.hit();
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        self.closed.hit();
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
    ) -> Outcome {
        let this = self.get_mut();
        this.accepted.set(this.accepted.get() + 1);
        this.gate.hit();
        Outcome::CloseAfter
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Identity, storage::Shared<resident::State<'d>>, (), Fallible>,
        _: R,
        _: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        Outcome::Continue
    }
}
