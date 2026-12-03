use dope_core::random::Seed;
use dope_manifold::network::connection::egress::exec::Fallible;
use o3::buffer::write::{Sink as _, consume, consume::scope};
pub mod eof;
pub mod wire;

use std::{cell::Cell, convert, mem::MaybeUninit, pin::Pin, rc::Rc, time::Duration};

use dope_core::{
    driver::{self, route::Identity},
    io::socket,
};
use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::slot::types::CloseGate;
use dope_manifold::network::wire::receive::scoped;
use dope_manifold::network::wire::{open, terminal};
use dope_manifold::{
    app::receive::{self, Outcome, limits::Budget},
    network::listener::{
        conn::{
            self, deadline, write,
            write::{body, error},
        },
        handler::{self, Application, failures},
    },
};
use dope_test::harness::{
    observe::VecCellExt as _,
    signals::{Gate, Progress as _},
};
use o3::buffer::bytes::TryRetain;
use o3::buffer::hold::limits;
use o3::buffer::storage::Shared;
use o3::mem::{Rejected, slot::Occupied, slot::raw::Vacant};
use wire::{Event, Wire};

pub struct Probe<F, const GATED: bool = false> {
    pub(crate) close: Gate,
    pub(crate) retired: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
    pub(crate) ingress: Ingress,
    pub(crate) observe: F,
}

pub enum Observation<'d> {
    Deadline(Result<(), deadline::Error>),
    Write(Result<(), error::Admission>),
    Prefix(consume::Error),
    Empty,
    Finish(scope::Error),
    Owned(Result<(), Rejected<Occupied<'d, (egress::NonEmpty<Shared>, ())>, body::Error>>),
    Replay,
    Failure(Option<&'d conn::Failure>),
}

pub enum Ingress {
    Fail,
    AcceptFailure(receive::Failure),
    Rejected(Gate),
    Close,
    Reply,
    Owned(Option<egress::NonEmpty<Shared>>),
    Armed(Rc<wire::Probe>),
    Hold,
    Held,
    HalfClose(Gate),
    Shutting(Gate),
    Released,
}

pub const OWNED_REPLY: &[u8] = concat!(
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "c",
)
.as_bytes();

pub enum Scope {
    First,
    Repeat,
}

pub struct Failure;
impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const GATED: bool>
    Application<'w, 'd, ID> for Probe<F, GATED>
{
    type Conn = ();
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Failure;
    type Egress = Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Coupled<GATED>;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn timing(&self) -> handler::Timing {
        match &self.ingress {
            Ingress::Armed(_) | Ingress::Hold | Ingress::HalfClose(_) => {
                handler::Timing::Timeout(Duration::from_millis(100))
            }
            Ingress::Fail
            | Ingress::AcceptFailure(_)
            | Ingress::Rejected(_)
            | Ingress::Close
            | Ingress::Reply
            | Ingress::Owned(_)
            | Ingress::Held
            | Ingress::Shutting(_)
            | Ingress::Released => handler::Timing::default(),
        }
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, Shared, (), Fallible>,
    ) -> Outcome {
        match &self.get_mut().ingress {
            Ingress::AcceptFailure(cause) => Outcome::Failed(*cause),
            _ => Outcome::Continue,
        }
    }

    fn close(self: Pin<&mut Self>, _: &mut (), _: conn::Id<'d, ID>) {
        let this = self.get_mut();
        this.events.push(Event::Close);
        this.close.hit();
    }

    fn is_blocked(
        self: Pin<&Self>,
        _: &(),
        _: conn::Ref<'_, 'w, 'd, ID, Wire>,
        pending: egress::Pending,
    ) -> bool {
        GATED && matches!(&self.get_ref().ingress, Ingress::Armed(probe) if probe.chunk.hits() != 0)
            || matches!(pending, egress::Pending::Present)
    }

    fn timeout(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Wire, Shared, (), Fallible>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        let this = self.get_mut();
        match &this.ingress {
            Ingress::HalfClose(peer) => {
                let events = this.events.take();
                let sent = events.contains(&Event::ControlSent);
                this.events.set(events);
                if sent {
                    this.ingress = Ingress::Shutting(peer.clone());
                    this.events.push(Event::ShutdownRequested);
                    conn.shutdown();
                    conn.wake_target().wake();
                }
                return handler::Timeout::Continue(handler::Deadline::Ensure(
                    driver.driver_ref().clock().now(),
                ));
            }
            Ingress::Shutting(peer) => {
                if peer.hits() == 0 || matches!(conn.pending_output(), egress::Pending::Present) {
                    return handler::Timeout::Continue(handler::Deadline::Ensure(
                        driver.driver_ref().clock().now(),
                    ));
                }
                this.events.push(Event::PeerEof);
                this.ingress = Ingress::Released;
                conn.wake_target().wake();
                return handler::Timeout::Continue(handler::Deadline::Clear);
            }
            _ => {}
        }
        this.events.push(Event::Timeout);
        match &mut this.ingress {
            ingress @ (Ingress::Armed(_) | Ingress::Held) => {
                *ingress = Ingress::Released;
                conn.wake_target().wake();
                handler::Timeout::Continue(handler::Deadline::Clear)
            }
            Ingress::Fail
            | Ingress::AcceptFailure(_)
            | Ingress::Rejected(_)
            | Ingress::Close
            | Ingress::Reply
            | Ingress::Owned(_)
            | Ingress::Hold
            | Ingress::HalfClose(_)
            | Ingress::Shutting(_)
            | Ingress::Released => handler::Timeout::Discard,
        }
    }

    fn eof(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Wire, Shared, (), Fallible>,
        _: receive::End,
        driver: &mut driver::Local<'d>,
    ) {
        let this = self.get_mut();
        this.events.push(Event::Eof);
        if matches!(this.ingress, Ingress::Hold | Ingress::HalfClose(_)) {
            if matches!(this.ingress, Ingress::Hold) {
                this.ingress = Ingress::Held;
            }
            (this.observe)(Observation::Deadline(
                conn.try_ensure_deadline(driver.driver_ref().clock().now()),
            ));
        }
    }

    fn close_gate(self: Pin<&Self>, _: &(), _: conn::Ref<'_, 'w, 'd, ID, Wire>) -> CloseGate {
        if matches!(
            self.ingress,
            Ingress::Held | Ingress::HalfClose(_) | Ingress::Shutting(_) | Ingress::Rejected(_)
        ) {
            CloseGate::Deferred
        } else {
            CloseGate::Immediate
        }
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: conn::Ctx<'_, 'w, 'd, ID, Wire, Shared, (), Fallible>,
        chunk: R,
        driver: &mut driver::Local<'d>,
    ) -> Outcome
    where
        'w: 'call,
    {
        let this = self.get_mut();
        this.events.push(Event::Chunk(chunk.as_ref().to_vec()));
        match &mut this.ingress {
            Ingress::Armed(probe) => {
                (this.observe)(Observation::Deadline(
                    conn.try_ensure_deadline(driver.driver_ref().clock().now()),
                ));
                probe.chunk.hit();
                Outcome::Continue
            }
            Ingress::Fail => Outcome::Failed(receive::Failure::Contract),
            Ingress::AcceptFailure(cause) => Outcome::Failed(*cause),
            Ingress::Rejected(ready) => {
                conn.reject_write(body::Failure::Capacity(write::Reject::Header));
                ready.hit();
                Outcome::Continue
            }
            Ingress::Hold | Ingress::Held | Ingress::HalfClose(_) | Ingress::Shutting(_) => {
                Outcome::Continue
            }
            Ingress::Reply => {
                let mut slot = MaybeUninit::uninit();
                let result = match conn.try_prefix(driver, &mut slot) {
                    Ok(mut output) => {
                        if let Err(cause) = output.get_mut().header().write_slice(b"reply") {
                            (this.observe)(Observation::Prefix(cause));
                            return Outcome::Failed(receive::Failure::Contract);
                        }
                        write::Output::finish(output, write::End::Open);
                        Ok(())
                    }
                    Err(cause) => Err(cause),
                };
                (this.observe)(Observation::Write(result));
                Outcome::Continue
            }
            Ingress::Owned(body) => {
                this.events.push(Event::Owned(
                    body.as_ref().map(|body| body.as_inner().as_ref().len()),
                ));
                let Some(body) = body.take() else {
                    return Outcome::Failed(receive::Failure::Contract);
                };
                let mut place = MaybeUninit::uninit();
                let body = Vacant::new(&mut place).insert((body, ()));
                (this.observe)(Observation::Owned(conn.admit(body, driver)));
                Outcome::Continue
            }
            Ingress::Close | Ingress::Released => Outcome::CloseAfter,
        }
    }

    fn retired(self: Pin<&mut Self>, _: &mut (), conn: conn::Retired<'_, 'd, ID>) {
        let this = self.get_mut();
        if let Some(conn::Failure::Application(cause)) = conn.failure() {
            this.events.push(Event::Application(*cause));
        }
        if matches!(this.ingress, Ingress::Rejected(_)) {
            (this.observe)(Observation::Failure(conn.failure()));
        }
        this.events.push(Event::Retired);
        this.retired.hit();
    }
}

impl<'w, 'd: 'w, ID: Identity, F, const GATED: bool> failures::Policy<'w, 'd, Probe<F, GATED>, ID>
    for Failure
where
    F: for<'v> Fn(Observation<'v>) + Unpin,
{
    fn open_failed(_: Pin<&mut Probe<F, GATED>>, cause: open::Error<'w, Wire>) {
        cause.eliminate()
    }

    fn peer(app: Pin<&mut Probe<F, GATED>>, cause: socket::Error) {
        app.get_mut().events.push(Event::Peer(cause));
    }

    fn wire_failed<'e>(
        app: Pin<&mut Probe<F, GATED>>,
        _: &mut (),
        conn: conn::Ctx<'e, 'w, 'd, ID, Wire, Shared, (), Fallible>,
        cause: terminal::Error<'w, Wire>,
    ) {
        let this = app.get_mut();
        let (cause, closing) = cause.into_parts();
        this.events
            .push(Event::Wire(cause, closing, conn.id().index().into_usize()));
    }
}

pub struct Scoped<F> {
    pub(crate) close: Gate,
    pub(crate) retired: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
    pub(crate) observe: F,
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin> Application<'w, 'd, ID>
    for Scoped<F>
{
    type Conn = Scope;
    type Build = convert::Infallible;
    type Wire = Wire;
    type WireFailure = Failure;
    type Egress = Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Scoped;

    fn build_failed(self: Pin<&mut Self>, cause: Self::Build) {
        match cause {}
    }

    fn connection(self: Pin<&Self>, _: &Seed) -> Result<Self::Conn, Self::Build> {
        Ok(Scope::First)
    }

    fn close(self: Pin<&mut Self>, _: &mut Scope, _: conn::Id<'d, ID>) {
        let this = self.get_mut();
        this.events.push(Event::Close);
        this.close.hit();
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Scope,
        _: conn::Ctx<'_, 'w, 'd, ID, Wire, Shared, (), Fallible>,
        chunk: scoped::Input<'s, 'w, 'd, Wire>,
        _: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.get_mut();
        let Some(head) = chunk.head() else {
            (this.observe)(Observation::Empty);
            return Ok(Outcome::Failed(receive::Failure::Contract));
        };
        this.events
            .push(Event::Chunk(head.input().as_ref().to_vec()));
        match state {
            Scope::First => {
                *state = Scope::Repeat;
                Err(head.defer())
            }
            Scope::Repeat => {
                let next = match head.finish() {
                    Ok(next) => next,
                    Err(cause) => {
                        (this.observe)(Observation::Finish(cause));
                        return Ok(Outcome::Failed(receive::Failure::Contract));
                    }
                };
                next.settle()?;
                (this.observe)(Observation::Replay);
                Ok(Outcome::Continue)
            }
        }
    }

    fn retired(self: Pin<&mut Self>, _: &mut Scope, conn: conn::Retired<'_, 'd, ID>) {
        let this = self.get_mut();
        if let Some(conn::Failure::Application(cause)) = conn.failure() {
            this.events.push(Event::Application(*cause));
        }
        this.events.push(Event::Retired);
        this.retired.hit();
    }
}

impl<'w, 'd: 'w, ID: Identity, F> failures::Policy<'w, 'd, Scoped<F>, ID> for Failure
where
    F: for<'v> Fn(Observation<'v>) + Unpin,
{
    fn open_failed(_: Pin<&mut Scoped<F>>, cause: open::Error<'w, Wire>) {
        cause.eliminate()
    }

    fn peer(app: Pin<&mut Scoped<F>>, cause: socket::Error) {
        app.get_mut().events.push(Event::Peer(cause));
    }

    fn wire_failed<'e>(
        app: Pin<&mut Scoped<F>>,
        _: &mut Scope,
        conn: conn::Ctx<'e, 'w, 'd, ID, Wire, Shared, (), Fallible>,
        cause: terminal::Error<'w, Wire>,
    ) {
        let this = app.get_mut();
        let (cause, closing) = cause.into_parts();
        this.events
            .push(Event::Wire(cause, closing, conn.id().index().into_usize()));
    }
}
