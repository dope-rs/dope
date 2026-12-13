use crate::common::manifold::listener::try_reply;
use dope_core::driver::Seed;
use dope_manifold::network::conn::egress::exec::Fallible;
use o3::buffer::resident;
pub mod eof;
pub mod wire;

use std::{cell::Cell, convert, pin::Pin};

use dope_core::{
    driver::{
        self, result,
        route::{self, Identity, indices::SlotIndex},
        settings,
    },
    io::socket::install,
    ring::{Engine, Spec},
};
use dope_manifold::network::conn::egress;
use dope_manifold::network::conn::slot::types::CloseGate;
use dope_manifold::network::wire::receive::scoped;
use dope_manifold::network::wire::terminal;
use dope_manifold::{
    app::receive::{self, Outcome, limits::Budget},
    network::listener::{
        conn::{self, write},
        handler::{self, Application, events, failures},
    },
};
use dope_test::harness::{
    observe::VecCellExt as _,
    signals::{LocalGateRef, Progress as _},
};
use o3::alloc;
use o3::buffer::bytes::TryRetain;
use o3::buffer::hold::limits;
use o3::buffer::storage::Shared;
use o3::mem::{self, slot};
use wire::{Event, Wire};

pub struct Probe<'a, const GATED: bool = false> {
    pub(crate) wire: &'a wire::Probe,
    pub(crate) ingress: Ingress<'a>,
}

pub enum Ingress<'a> {
    Fail,
    AcceptFailure(receive::Failure),
    Rejected(LocalGateRef<'a>),
    Close,
    Reply,
    Owned(Option<egress::NonEmpty<Shared>>),
    Saturate(Option<egress::NonEmpty<Shared>>, LocalGateRef<'a>),
    Armed,
    Hold,
    Held,
    HalfClose(LocalGateRef<'a>),
    Shutting(LocalGateRef<'a>),
    Released,
}

pub const OWNED_REPLY: &[u8] = concat!(
    "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
    "c",
)
.as_bytes();

#[derive(Debug)]
pub enum FillError {
    Socket(install::Error),
    Storage(alloc::Error),
    Receive(result::SubmitError),
    Cancel(<Engine as Spec>::Reject),
    Completed,
    Available,
}

pub struct Pressure;

impl settings::Profile for Pressure {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<{ Self::LIMIT }, 64>();
}

impl Pressure {
    const LIMIT: u32 = 8;
    pub const SLOT: SlotIndex = SlotIndex::fixed::<{ route::SLOT_MASK as u32 }>();

    pub(crate) fn fill<ID: Identity>(driver: &mut driver::Local<'_>) -> Result<(), FillError> {
        use dope_core::{
            dope_sys::engine::admit,
            driver::retained::flight,
            io::socket::{Config, install::Install},
        };
        use o3::base::num::Epoch;

        let (socket, _) = Install::bind_udp(
            driver,
            ([127, 0, 0, 1], 0).into(),
            Config::<false>::for_datagram(None),
        )
        .map_err(FillError::Socket)?;
        let slots = driver
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::fixed::<1>()))
            .map_err(FillError::Storage)?
            .slots();
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(Self::SLOT, Epoch::INITIAL);
        let recv = slots
            .recv(driver, &socket, target)
            .map_err(FillError::Receive)?;
        for _ in 0..Self::LIMIT {
            match recv.try_cancel(&mut *driver) {
                Ok(admit::Cancelled::Submitted) => {}
                Ok(admit::Cancelled::Completed) => return Err(FillError::Completed),
                Err(admit::Error::Full(_)) => return Ok(()),
                Err(admit::Error::Rejected(error)) => return Err(FillError::Cancel(error)),
            }
        }
        Err(FillError::Available)
    }
}

pub enum Scope {
    First,
    Repeat,
}

pub struct Failure;

impl Failure {
    fn open(events: &Cell<Vec<Event>>, cause: failures::Open<'_, Wire>) {
        match cause {
            failures::Open::Wire(cause) => cause.eliminate(),
            failures::Open::Peer(cause) => events.push(Event::Peer(cause)),
        }
    }

    fn wire(events: &Cell<Vec<Event>>, cause: terminal::Error<'_, Wire>, index: usize) {
        let (cause, closing) = cause.into_parts();
        events.push(Event::Wire(cause, closing, index));
    }
}
impl<'w, 'd: 'w, ID: Identity, const GATED: bool> Application<'w, 'd, ID> for Probe<'_, GATED> {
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
        GATED && matches!(self.ingress, Ingress::Armed) && self.wire.chunk.hits() != 0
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
                let mut events = this.wire.events.take();
                if matches!(events.last(), Some(Event::ControlSent)) {
                    this.ingress = Ingress::Shutting(*peer);
                    events.push(Event::ShutdownRequested);
                    conn.shutdown();
                    conn.control().wake_target().wake();
                }
                this.wire.events.set(events);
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
                this.wire.observe(Event::PeerEof);
                this.ingress = Ingress::Released;
                conn.control().wake_target().wake();
                return handler::Timeout::Continue(handler::Deadline::Clear);
            }
            _ => {}
        }
        this.wire.observe(Event::Timeout);
        match &mut this.ingress {
            ingress @ (Ingress::Armed | Ingress::Held) => {
                *ingress = Ingress::Released;
                conn.control().wake_target().wake();
                handler::Timeout::Continue(handler::Deadline::Clear)
            }
            _ => handler::Timeout::Discard,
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
        this.wire.observe(Event::Chunk(chunk.as_ref().to_vec()));
        match &mut this.ingress {
            Ingress::Armed => {
                assert!(conn.try_ensure(driver.driver_ref().clock().now()).is_ok());
                this.wire.chunk.hit();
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
                let result = try_reply(&mut conn, driver, b"reply", write::End::Open);
                assert!(result.is_ok(), "{result:?}");
                Outcome::Continue
            }
            Ingress::Owned(body) | Ingress::Saturate(body, _) => {
                this.wire.observe(Event::Owned(
                    body.as_ref().map(|body| body.as_inner().as_ref().len()),
                ));
                let Some(body) = body.take() else {
                    return Outcome::Failed(receive::Failure::Contract);
                };
                let mut place = mem::raw::Storage::new(());
                let body = place.insert((body, ()));
                let sent = conn.try_send(body, driver);
                assert!(sent.is_ok());
                if matches!(this.ingress, Ingress::Saturate(..)) {
                    let filled = Pressure::fill::<ID>(driver);
                    assert!(filled.is_ok(), "{filled:?}");
                    return Outcome::Failed(receive::Failure::Contract);
                }
                Outcome::Continue
            }
            Ingress::Close | Ingress::Released => Outcome::CloseAfter,
        }
    }

    fn released(
        self: Pin<&mut Self>,
        _: conn::Id<'d, ID>,
        body: slot::Occupied<'_, Self::Egress>,
        (): (),
        cause: handler::Disposition,
    ) {
        if let Ingress::Saturate(_, released) = &self.ingress {
            assert_eq!(body.as_ref(), b"unsent");
            assert!(cause == handler::Disposition::Closed);
            released.hit();
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, const GATED: bool> events::Activity<'w, 'd, ID, Self>
    for Probe<'_, GATED>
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
            this.wire.observe(Event::Eof);
            if matches!(this.ingress, Ingress::Hold | Ingress::HalfClose(_)) {
                if matches!(this.ingress, Ingress::Hold) {
                    this.ingress = Ingress::Held;
                }
                assert!(conn.try_ensure(driver.driver_ref().clock().now()).is_ok());
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, const GATED: bool> events::Closing<'w, 'd, ID, Self>
    for Probe<'_, GATED>
{
    fn closing(self: Pin<&mut Self>, _: &mut (), end: events::End<'_, 'd, ID>) {
        use dope_core::driver::result::SubmitCause;
        use dope_manifold::{client::conn::Transmit, network::conn::event::SendFailure};

        if let events::End::Retired(conn) = &end {
            match &self.ingress {
                Ingress::Rejected(_) => {
                    assert!(conn.failure().map(conn::Failure::cause) == Some(conn.cause));
                    assert!(matches!(
                        conn.failure(),
                        Some(conn::Failure::Write(egress::Failure::Capacity(
                            egress::Reject::Header
                        )))
                    ));
                }
                Ingress::Saturate(_, released) => {
                    assert!(matches!(
                        conn.transmit(),
                        Some(conn::Transmit::Send(Transmit::Rejected(SendFailure::Terminal(error))))
                            if error.cause() == SubmitCause::Full
                    ));
                    assert_eq!(released.hits(), 1);
                }
                _ => {}
            }
        }
        self.wire.end(end);
    }
}

impl<'w, 'd: 'w, ID: Identity, const GATED: bool> failures::Policy<'w, 'd, Probe<'_, GATED>, ID>
    for Failure
{
    fn open_failed(app: Pin<&mut Probe<'_, GATED>>, cause: failures::Open<'w, Wire>) {
        Self::open(&app.wire.events, cause);
    }

    fn wire_failed<'e>(
        app: Pin<&mut Probe<'_, GATED>>,
        _: &mut (),
        conn: crate::common::Context<'e, 'w, 'd, ID, Probe<'_, GATED>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        Self::wire(&app.wire.events, cause, conn.id().index().into_usize());
    }
}

pub struct Scoped<'a>(pub(crate) &'a wire::Probe);

impl<'w, 'd: 'w, ID: Identity> Application<'w, 'd, ID> for Scoped<'_> {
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
        let Some(head) = chunk else {
            self.0.observe(Event::Empty);
            return Ok(Outcome::Failed(receive::Failure::Contract));
        };
        self.0.observe(Event::Chunk(head.input().as_ref().to_vec()));
        match state {
            Scope::First => {
                *state = Scope::Repeat;
                Err(head.defer())
            }
            Scope::Repeat => {
                let next = match head.finish() {
                    Ok(next) => next,
                    Err(cause) => {
                        self.0.observe(Event::Finish(cause));
                        return Ok(Outcome::Failed(receive::Failure::Contract));
                    }
                };
                scoped::Head::settle(next)?;
                Ok(Outcome::Continue)
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity> events::Closing<'w, 'd, ID, Self> for Scoped<'_> {
    fn closing(self: Pin<&mut Self>, _: &mut Scope, end: events::End<'_, 'd, ID>) {
        self.0.end(end);
    }
}

impl<'w, 'd: 'w, ID: Identity> failures::Policy<'w, 'd, Scoped<'_>, ID> for Failure {
    fn open_failed(app: Pin<&mut Scoped<'_>>, cause: failures::Open<'w, Wire>) {
        Self::open(&app.0.events, cause);
    }

    fn wire_failed<'e>(
        app: Pin<&mut Scoped<'_>>,
        _: &mut Scope,
        conn: crate::common::Context<'e, 'w, 'd, ID, Scoped<'_>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        Self::wire(&app.0.events, cause, conn.id().index().into_usize());
    }
}
