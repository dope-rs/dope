use dope_core::driver::Seed;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::resident;
use o3::buffer::write::{
    Sink as _,
    consume::{self, scope},
};
pub mod eof;
pub mod wire;

use std::{cell::Cell, convert, mem::MaybeUninit, pin::Pin, rc::Rc};

use dope_core::driver::{self, route::Identity};
use dope_manifold::network::conn::egress;
use dope_manifold::network::conn::slot::types::CloseGate;
use dope_manifold::network::wire::receive::scoped;
use dope_manifold::network::wire::terminal;
use dope_manifold::{
    app::receive::{self, Outcome, limits::Budget},
    network::listener::{
        conn::{
            self, deadline,
            write::{self, body, error},
        },
        handler::{self, Application, events, failures},
    },
};
use dope_test::harness::{
    observe::VecCellExt as _,
    signals::{Gate, Progress as _},
};
use o3::buffer::bytes::TryRetain;
use o3::buffer::hold::limits;
use o3::buffer::storage::Shared;
use o3::mem::{Rejected, slot};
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
    Owned(Result<(), &'d body::Error>),
    Replay,
    Failure(Option<&'d conn::Failure>),
}

impl Ingress {
    pub fn success(event: Observation<'_>) {
        assert!(matches!(
            event,
            Observation::Deadline(Ok(()))
                | Observation::Write(Ok(()))
                | Observation::Owned(Ok(()))
                | Observation::Replay
        ));
    }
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
    type Native = crate::common::Fixed;
    type WireFailure = Failure;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, GATED, true>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<Self::Conn, Self::Build> {
        Ok(())
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut (),
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
    ) -> Outcome {
        match &self.get_mut().ingress {
            Ingress::AcceptFailure(cause) => Outcome::Failed(*cause),
            _ => Outcome::Continue,
        }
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
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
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
                    conn.control().wake_target().wake();
                }
                return handler::Timeout::Continue(handler::Deadline::Ensure(
                    driver.driver_ref().clock().now(),
                ));
            }
            Ingress::Shutting(peer) => {
                if peer.hits() == 0 || matches!(conn.pending(), egress::Pending::Present) {
                    return handler::Timeout::Continue(handler::Deadline::Ensure(
                        driver.driver_ref().clock().now(),
                    ));
                }
                this.events.push(Event::PeerEof);
                this.ingress = Ingress::Released;
                conn.control().wake_target().wake();
                return handler::Timeout::Continue(handler::Deadline::Clear);
            }
            _ => {}
        }
        this.events.push(Event::Timeout);
        match &mut this.ingress {
            ingress @ (Ingress::Armed(_) | Ingress::Held) => {
                *ingress = Ingress::Released;
                conn.control().wake_target().wake();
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
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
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
                    conn.try_ensure(driver.driver_ref().clock().now()),
                ));
                probe.chunk.hit();
                Outcome::Continue
            }
            Ingress::Fail => Outcome::Failed(receive::Failure::Contract),
            Ingress::AcceptFailure(cause) => Outcome::Failed(*cause),
            Ingress::Rejected(ready) => {
                conn.reject(conn::Failure::Write(egress::Failure::Capacity(
                    egress::Reject::Header,
                )));
                ready.hit();
                Outcome::Continue
            }
            Ingress::Hold | Ingress::Held | Ingress::HalfClose(_) | Ingress::Shutting(_) => {
                Outcome::Continue
            }
            Ingress::Reply => {
                let mut backing = MaybeUninit::uninit();
                let result = match write::raw::Turn::try_prefix(&mut conn, driver, &mut backing) {
                    Ok(mut output) => {
                        if let Err(cause) = output.get_mut().header().write_slice(b"reply") {
                            (this.observe)(Observation::Prefix(cause));
                            return Outcome::Failed(receive::Failure::Contract);
                        }
                        drop(write::raw::Turn::finish(output, write::End::Open));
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
                let body = slot::Vacant::new(&mut place).insert((body, ()));
                let sent = conn.try_send(body, driver);
                (this.observe)(Observation::Owned(
                    sent.as_ref().map_err(Rejected::error).copied(),
                ));
                Outcome::Continue
            }
            Ingress::Close | Ingress::Released => Outcome::CloseAfter,
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const GATED: bool>
    events::Activity<'w, 'd, ID, Self> for Probe<F, GATED>
{
    fn wake(
        self: Pin<&mut Self>,
        _: &mut (),
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Eof(_) = reason {
            let this = self.get_mut();
            this.events.push(Event::Eof);
            if matches!(this.ingress, Ingress::Hold | Ingress::HalfClose(_)) {
                if matches!(this.ingress, Ingress::Hold) {
                    this.ingress = Ingress::Held;
                }
                (this.observe)(Observation::Deadline(
                    conn.try_ensure(driver.driver_ref().clock().now()),
                ));
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const GATED: bool>
    events::Closing<'w, 'd, ID, Self> for Probe<F, GATED>
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                let this = self.get_mut();
                this.events.push(Event::Close);
                this.close.hit();
            }
            events::End::Retired(conn) => {
                let this = self.get_mut();
                if let Some(conn::Failure::Application(cause)) = conn.failure() {
                    this.events.push(Event::Application(*cause));
                }
                if matches!(this.ingress, Ingress::Rejected(_)) {
                    assert!(conn.failure().map(conn::Failure::cause) == Some(conn.cause()));
                    (this.observe)(Observation::Failure(conn.failure()));
                }
                this.events.push(Event::Retired);
                this.retired.hit();
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F, const GATED: bool> failures::Policy<'w, 'd, Probe<F, GATED>, ID>
    for Failure
where
    F: for<'v> Fn(Observation<'v>) + Unpin,
{
    fn open_failed(app: Pin<&mut Probe<F, GATED>>, cause: failures::Open<'w, Wire>) {
        match cause {
            failures::Open::Wire(cause) => cause.eliminate(),
            failures::Open::Peer(cause) => app.get_mut().events.push(Event::Peer(cause)),
        }
    }

    fn wire_failed<'e>(
        app: Pin<&mut Probe<F, GATED>>,
        _: &mut (),
        conn: crate::common::Context<'e, 'w, 'd, ID, Probe<F, GATED>>,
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
    type Native = crate::common::Fixed;
    type WireFailure = Failure;
    type Activity = ();
    type Closing = events::Enabled;
    type Egress = Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Scoped, false, false>;
    type Peer = ();

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        (): (),
        _: &resident::Budget<'d, ID::Path>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(Scope::First)
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut Scope,
        _: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: Option<scoped::Head<'s, 'w, 'd, Wire, ID::Path>>,
        _: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let this = self.get_mut();
        let Some(head) = chunk else {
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
                scoped::Head::settle(next)?;
                (this.observe)(Observation::Replay);
                Ok(Outcome::Continue)
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin>
    events::Closing<'w, 'd, ID, Self> for Scoped<F>
{
    fn closing(self: Pin<&mut Self>, _: &mut Scope, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { .. } => {
                let this = self.get_mut();
                this.events.push(Event::Close);
                this.close.hit();
            }
            events::End::Retired(conn) => {
                let this = self.get_mut();
                if let Some(conn::Failure::Application(cause)) = conn.failure() {
                    this.events.push(Event::Application(*cause));
                }
                this.events.push(Event::Retired);
                this.retired.hit();
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F> failures::Policy<'w, 'd, Scoped<F>, ID> for Failure
where
    F: for<'v> Fn(Observation<'v>) + Unpin,
{
    fn open_failed(app: Pin<&mut Scoped<F>>, cause: failures::Open<'w, Wire>) {
        match cause {
            failures::Open::Wire(cause) => cause.eliminate(),
            failures::Open::Peer(cause) => app.get_mut().events.push(Event::Peer(cause)),
        }
    }

    fn wire_failed<'e>(
        app: Pin<&mut Scoped<F>>,
        _: &mut Scope,
        conn: crate::common::Context<'e, 'w, 'd, ID, Scoped<F>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        let this = app.get_mut();
        let (cause, closing) = cause.into_parts();
        this.events
            .push(Event::Wire(cause, closing, conn.id().index().into_usize()));
    }
}
