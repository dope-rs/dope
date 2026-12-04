use std::net::IpAddr;
use {
    dope_core::driver::{self, Seed, route},
    dope_manifold::{
        app::receive::{Borrowed, Outcome},
        network::{
            conn::egress::exec::Fallible,
            listener::{
                conn,
                handler::{Application, events, failures},
            },
            wire::{
                self, Identity, failure, open,
                receive::{self, mode},
                send::reclaim,
                terminal,
            },
        },
    },
    dope_test::harness::{observe::Trace, signals::Gate},
    o3::{
        alloc,
        buffer::{bytes::TryRetain, resident, storage},
    },
    std::{cell::Cell, convert, pin::Pin, rc::Rc},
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
    type Reclaim = reclaim::OnComplete;
}

pub struct Opening {
    pub(crate) accepted: Rc<Cell<u32>>,
    pub(crate) gate: Gate,
    pub(crate) failed: Gate,
}

impl<'w, 'd: 'w, ID: route::Identity> failures::Policy<'w, 'd, Opening, ID> for Opening {
    fn open_failed(app: Pin<&mut Self>, cause: failures::Open<'w, Wire>) {
        if let failures::Open::Wire(cause) = cause {
            let Open = cause.into_cause();
            app.get_mut().failed.hit();
        }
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
    type Activity = ();
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = Borrowed;

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        _: Option<&IpAddr>,
    ) -> Result<Self::Conn, Self::Build> {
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

impl failures::Build<Allocation> for alloc::Error {
    fn rejected(self, app: Pin<&mut Allocation>) {
        app.causes.record(self);
        app.failed.hit();
    }
}

impl<'w, 'd: 'w, ID: route::Identity> Application<'w, 'd, ID> for Allocation {
    type Conn = ();
    type Build = alloc::Error;
    type Wire = Identity;
    type WireFailure = failures::Close;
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
    ) -> Result<Self::Conn, Self::Build> {
        assert!(peer.is_none());
        if self.reject.replace(false) {
            return Err(alloc::Error::Overflow);
        }
        Ok(())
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

impl<'w, 'd: 'w, ID: route::Identity> events::Closing<'w, 'd, ID, Self> for Allocation {
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        if let events::End::Closing(_) = end {
            self.closed.hit();
        }
    }
}
