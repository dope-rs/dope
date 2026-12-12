use dope_manifold::network::conn::egress::{self, exec::Fallible};
use o3::buffer::resident;
use o3::buffer::write::Sink as _;
use std::mem::MaybeUninit;
use std::{cell::Cell, convert, pin::Pin, rc::Rc, time::Duration};

use dope_core::driver::{self, Seed, route::Identity, schedule::ready::task::owner::Identity as _};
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
    signals::{Gate, Progress as _},
};
use o3::buffer::bytes::TryRetain;
use o3::buffer::hold::limits;
use o3::buffer::storage::Shared;

use crate::common::manifold::listener::terminal::{
    Failure, Observation,
    wire::{Event, Wire},
};

pub struct Probe<F, const CONTROL: bool = false> {
    pub(crate) ready: Gate,
    pub(crate) release: Gate,
    pub(crate) eof: Gate,
    pub(crate) finish: Gate,
    pub(crate) close: Gate,
    pub(crate) retired: Gate,
    pub(crate) events: Rc<Cell<Vec<Event>>>,
    pub(crate) observe: F,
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

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const CONTROL: bool>
    Application<'w, 'd, ID> for Probe<F, CONTROL>
{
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
        let this = self.get_mut();
        let Some(head) = chunk else {
            (this.observe)(Observation::Empty);
            return Ok(Outcome::Failed(receive::Failure::Contract));
        };
        this.ready.hit();
        if matches!(*state, State::First) {
            *state = State::Pending;
            (this.observe)(Observation::Deadline(
                conn.try_ensure(driver.driver_ref().clock().now()),
            ));
            let (lane, epoch) = conn.id().parts();
            this.events.push(Event::Generation(lane, epoch));
            if !CONTROL {
                this.events
                    .push(Event::Deferred(head.input().as_ref().to_vec()));
                let mut backing = MaybeUninit::uninit();
                let result = match write::raw::Turn::try_prefix(&mut conn, driver, &mut backing) {
                    Ok(mut output) => {
                        if let Err(cause) = output.get_mut().header().write_slice(b"before") {
                            (this.observe)(Observation::Prefix(cause));
                            return Ok(Outcome::Failed(receive::Failure::Contract));
                        }
                        drop(write::raw::Turn::finish(output, write::End::Open));
                        Ok(())
                    }
                    Err(cause) => Err(cause),
                };
                (this.observe)(Observation::Write(result));
                return Err(head.defer());
            }
        }
        if !CONTROL && this.release.hits() == 0 {
            return Err(head.defer());
        }
        this.events
            .push(Event::Chunk(head.input().as_ref().to_vec()));
        let next = match head.finish() {
            Ok(next) => next,
            Err(cause) => {
                (this.observe)(Observation::Finish(cause));
                return Ok(Outcome::Failed(receive::Failure::Contract));
            }
        };
        scoped::Head::settle(next)?;
        (this.observe)(Observation::Replay);
        *state = State::Consumed;
        Ok(Outcome::Continue)
    }
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const CONTROL: bool>
    events::Activity<'w, 'd, ID, Self> for Probe<F, CONTROL>
{
    fn wake(
        self: Pin<&mut Self>,
        state: &mut State,
        mut conn: crate::common::Context<'_, 'w, 'd, ID, Self>,
        driver: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Eof(_) = reason {
            let this = self.get_mut();
            let (lane, epoch) = conn.id().parts();
            this.events.push(Event::Generation(lane, epoch));
            this.events.push(Event::Eof);
            this.eof.hit();
            *state = State::Eof;
            if !CONTROL {
                let mut backing = MaybeUninit::uninit();
                let result = match write::raw::Turn::try_prefix(&mut conn, driver, &mut backing) {
                    Ok(mut output) => {
                        if let Err(cause) = output.get_mut().header().write_slice(b"after") {
                            (this.observe)(Observation::Prefix(cause));
                            return;
                        }
                        drop(write::raw::Turn::finish(output, write::End::Open));
                        Ok(())
                    }
                    Err(cause) => Err(cause),
                };
                (this.observe)(Observation::Write(result));
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const CONTROL: bool>
    events::Closing<'w, 'd, ID, Self> for Probe<F, CONTROL>
{
    fn closing(self: Pin<&mut Self>, _: &mut State, end: events::End<'_, 'd, ID>) {
        match end {
            events::End::Closing { id, .. } => {
                let this = self.get_mut();
                let (lane, epoch) = id.parts();
                this.events.push(Event::Generation(lane, epoch));
                this.events.push(Event::Close);
                this.close.hit();
            }
            events::End::Retired(_) => {
                let this = self.get_mut();
                this.events.push(Event::Retired);
                this.retired.hit();
            }
        }
    }
}

impl<'w, 'd: 'w, ID: Identity, F: for<'v> Fn(Observation<'v>) + Unpin, const CONTROL: bool>
    failures::Policy<'w, 'd, Probe<F, CONTROL>, ID> for Failure
{
    fn open_failed(app: Pin<&mut Probe<F, CONTROL>>, cause: failures::Open<'w, Wire>) {
        match cause {
            failures::Open::Wire(cause) => cause.eliminate(),
            failures::Open::Peer(cause) => app.get_mut().events.push(Event::Peer(cause)),
        }
    }

    fn wire_failed<'e>(
        app: Pin<&mut Probe<F, CONTROL>>,
        _: &mut State,
        conn: crate::common::Context<'e, 'w, 'd, ID, Probe<F, CONTROL>>,
        cause: terminal::Error<'w, Wire>,
    ) {
        let (cause, closing) = cause.into_parts();
        app.get_mut()
            .events
            .push(Event::Wire(cause, closing, conn.id().index().into_usize()));
    }
}
