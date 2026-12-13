use dope_manifold::network::conn::egress::{self, exec::Fallible};
use o3::buffer::storage;
use std::{cell::Cell, convert::Infallible, pin::Pin};

use dope_core::{
    driver::{self, Seed, route::KeyTag},
    io::event::Kind,
};
use dope_manifold::{
    app::receive,
    network::listener::{
        conn,
        handler::{self, events, failures},
    },
};
use dope_test::{
    harness::signals::Gate,
    turn::replay::{Action, Phase, Probe},
};
use o3::buffer::{bytes::TryRetain, resident};

use crate::common::manifold::listener::finish::close::control::Control;

#[derive(Default)]
pub struct State {
    pub(crate) hold: Cell<bool>,
    pub(crate) intercepted: Gate,
    pub(crate) parked: Cell<bool>,
    pub(crate) exhausted: Cell<bool>,
    pub(crate) early: Cell<usize>,
    pub(crate) received: Gate,
    pub(crate) bytes: Cell<usize>,
}

impl<'w, 'd: 'w> handler::Application<'w, 'd, KeyTag<0>> for &State {
    type Build = Infallible;
    type Conn = bool;
    type Wire = Control;
    type Native = crate::common::Fixed;
    type WireFailure = failures::Close;
    type Activity = events::Enabled;
    type Closing = ();
    type Egress = storage::Shared<resident::State<'d>>;
    type EgressTag = ();
    type EgressMode = Fallible;
    type Input = receive::Delivery<receive::Borrowed, true, true>;
    type Peer = ();

    fn connection(self: Pin<&Self>, _: &Seed, (): (), _: &()) -> Result<bool, Infallible> {
        Ok(true)
    }

    fn accept(
        self: Pin<&mut Self>,
        _: &mut bool,
        conn: crate::common::Context<'_, 'w, 'd, KeyTag<0>, Self>,
    ) -> receive::Outcome {
        conn.control().wake_target().wake();
        receive::Outcome::Continue
    }

    fn is_blocked(
        self: Pin<&Self>,
        state: &bool,
        _: conn::Ref<'_, 'w, 'd, KeyTag<0>, Control>,
        pending: egress::Pending,
    ) -> bool {
        *state || matches!(pending, egress::Pending::Present)
    }

    fn receive<'call, R: TryRetain>(
        self: Pin<&mut Self>,
        _: &mut bool,
        _: crate::common::Context<'_, 'w, 'd, KeyTag<0>, Self>,
        chunk: R,
        _: &mut driver::Local<'d>,
    ) -> receive::Outcome
    where
        'w: 'call,
    {
        self.early
            .set(self.early.get() + usize::from(!self.exhausted.get()));
        self.bytes.set(self.bytes.get() + chunk.as_ref().len());
        self.received.hit();
        receive::Outcome::Continue
    }
}

impl<'w, 'd: 'w> events::Activity<'w, 'd, KeyTag<0>, Self> for &State {
    fn wake(
        self: Pin<&mut Self>,
        state: &mut bool,
        conn: crate::common::Context<'_, 'w, 'd, KeyTag<0>, Self>,
        _: &mut driver::Local<'d>,
        reason: events::Wake,
    ) {
        if let events::Wake::Activate = reason {
            if !self.parked.get() {
                conn.control().wake_target().wake();
            } else if *state {
                *state = false;
                while conn.work().permit().is_some() {}
                self.exhausted.set(true);
            }
        }
    }
}

impl<'d> Probe<'d> for State {
    type Mark = bool;

    fn select(&self, event: &Kind<'d>, occupied: bool) -> Action<bool> {
        match event {
            Kind::RecvData(_) | Kind::Connect(_) if self.hold.get() => {
                assert!(!occupied, "one held native completion");
                self.intercepted.hit();
                Action::Hold
            }
            Kind::RecvData(_)
            | Kind::RecvEof(_)
            | Kind::RecvCancelled(_)
            | Kind::RecvExhausted(_)
            | Kind::RecvStarved(_)
            | Kind::RecvFailed(_) => Action::Forward(true),
            _ => Action::Forward(false),
        }
    }

    fn applied(&self, received: bool) {
        if received {
            self.parked.set(true);
        }
    }

    fn is_ready(&self, phase: Phase) -> bool {
        match phase {
            Phase::Park => !self.hold.get(),
            Phase::Stop => {
                self.hold.set(false);
                false
            }
            Phase::Progress => false,
        }
    }

    fn replayed<T>(&self, refused: Option<T>) -> Option<T> {
        refused
    }
}
