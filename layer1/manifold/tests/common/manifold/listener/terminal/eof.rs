use dope_manifold::network::conn::egress::{self, exec::Fallible};
use o3::buffer::resident;
use std::{convert, pin::Pin, time::Duration};

use dope_core::driver::{self, Seed, route::Identity, schedule::ready::node::owner::Identity as _};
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
use dope_test::harness::signals::{LocalGateRef, Progress as _};
use o3::buffer::bytes::TryRetain;
use o3::buffer::hold::limits;
use o3::buffer::storage::Shared;

use crate::common::manifold::listener::terminal::{
    Failure, try_reply,
    wire::{self, Event, Wire},
};

pub struct Probe<'a, const CONTROL: bool> {
    pub(crate) wire: &'a wire::Probe,
    pub(crate) ready: LocalGateRef<'a>,
    pub(crate) release: LocalGateRef<'a>,
    pub(crate) eof: LocalGateRef<'a>,
    pub(crate) finish: LocalGateRef<'a>,
}

#[derive(Clone, Copy)]
pub enum State {
    First,
    Pending,
    Released,
    Consumed,
    Eof,
    Closed,
}

impl<'w, 'd: 'w, ID: Identity, const CONTROL: bool> Application<'w, 'd, ID> for Probe<'_, CONTROL> {
    type Conn = State;
    type Build = convert::Infallible;
    type Wire = Wire;
    type Native = crate::common::Fixed;
    type WireFailure = Failure;
    type Activity = events::Enabled;
    type Closing = events::Enabled;
    type Egress = Shared;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Scoped, true, true>;
    type Peer = ();
    const TIMING: handler::Timing = handler::Timing::Timeout(Duration::from_millis(10));

    fn connection(
        self: Pin<&Self>,
        _: &Seed,
        (): (),
        _: &resident::Budget<'d, ID::Path>,
    ) -> Result<Self::Conn, Self::Build> {
        Ok(State::First)
    }

    fn timeout(
        self: Pin<&mut Self>,
        state: &mut State,
        conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
    ) -> handler::Timeout<'d> {
        if matches!(*state, State::Eof) && self.finish.hits() != 0 {
            *state = State::Closed;
            return handler::Timeout::CloseAfter;
        }
        if matches!(*state, State::Pending) && self.release.hits() != 0 {
            *state = State::Released;
            conn.control().wake_target().wake();
        }
        handler::Timeout::Continue(handler::Deadline::Ensure(driver.driver_ref().clock().now()))
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &State,
        _: conn::Ref<'_, 'w, 'd, ID, Wire>,
        pending: egress::Pending,
    ) -> bool {
        matches!(*state, State::Pending) || matches!(pending, egress::Pending::Present)
    }

    fn close_gate(
        self: Pin<&Self>,
        state: &State,
        _: conn::Ref<'_, 'w, 'd, ID, Wire>,
    ) -> CloseGate {
        if matches!(*state, State::Closed) {
            CloseGate::Immediate
        } else {
            CloseGate::Deferred
        }
    }

    fn retention(&self) -> Budget {
        Budget::new(limits::Bound::new(0), 4096)
    }

    fn receive<'s, R: TryRetain>(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        chunk: Option<scoped::Head<'s, 'w, 'd, Wire, ID::Path>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Outcome, scoped::Pending<'s>>
    where
        'w: 's,
    {
        let Some(head) = chunk else {
            self.wire.observe(Event::Empty);
            return Ok(Outcome::Failed(receive::Failure::Contract));
        };
        self.ready.hit();
        if matches!(*state, State::First) {
            *state = State::Pending;
            assert!(conn.try_ensure(driver.driver_ref().clock().now()).is_ok());
            let (lane, epoch) = conn.id().parts();
            self.wire.observe(Event::Generation(lane, epoch));
            if !CONTROL {
                self.wire
                    .observe(Event::Deferred(head.input().as_ref().to_vec()));
                let result = try_reply(&mut conn, driver, b"before", write::End::Open);
                assert!(result.is_ok(), "{result:?}");
                return Err(head.defer());
            }
        }
        if !CONTROL && self.release.hits() == 0 {
            return Err(head.defer());
        }
        self.wire
            .observe(Event::Chunk(head.input().as_ref().to_vec()));
        match head.finish() {
            Ok(next) => scoped::Head::settle(next)?,
            Err(cause) => {
                self.wire.observe(Event::Finish(cause));
                return Ok(Outcome::Failed(receive::Failure::Contract));
            }
        }
        *state = State::Consumed;
        Ok(Outcome::Continue)
    }
}

impl<'w, 'd: 'w, ID: Identity, const CONTROL: bool> events::Activity<'w, 'd, ID, Self>
    for Probe<'_, CONTROL>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Eof(_) = reason {
            let (lane, epoch) = conn.id().parts();
            self.wire.observe(Event::Generation(lane, epoch));
            self.wire.observe(Event::Eof);
            self.eof.hit();
            *state = State::Eof;
            if !CONTROL {
                let result = try_reply(&mut conn, driver, b"after", write::End::Open);
                assert!(result.is_ok(), "{result:?}");
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, const CONTROL: bool> events::Closing<'w, 'd, ID, Self>
    for Probe<'_, CONTROL>
{
    fn closing(self: Pin<&mut Self>, _: &mut State, end: events::End<'_, 'd, ID>) {
        if let events::End::Closing { id, .. } = &end {
            let (lane, epoch) = id.parts();
            self.wire.observe(Event::Generation(lane, epoch));
        }
        self.wire.end(end);
    }
}

impl<'w, 'd: 'w, ID: Identity, const CONTROL: bool> failures::Policy<'w, 'd, Probe<'_, CONTROL>, ID>
    for Failure
{
    fn open_failed(app: Pin<&mut Probe<'_, CONTROL>>, cause: failures::Open<'w, Wire>) {
        Self::open(&app.wire.events, cause);
    }

    fn wire_failed<'e>(
        app: Pin<&mut Probe<'_, CONTROL>>,
        _: &mut State,
        conn: crate::common::Context<'e, 'w, 'd, ID, Probe<'_, CONTROL>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        Self::wire(&app.wire.events, cause, conn.id().index().into_usize());
    }
}
