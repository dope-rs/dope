use dope_manifold::network::conn::egress::metadata::Queue;
use std::time::Duration;

use dope_core::driver::{self, route::KeyTag, settings};
use dope_manifold::{
    client::{
        app::{self, request},
        close::Reason,
        conn,
    },
    network::wire,
    timing::Policy,
};
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{base::time::Positive, buffer::storage::Shared};

use crate::common::manifold::client::{self, Case};

pub const MAX: usize = 1;
pub const LIMIT: Positive = Positive::from_millis::<120>();

pub struct Profile;

impl settings::Profile for Profile {
    const QUEUES: settings::QueueLayout = settings::QueueLayout::fixed::<64, 65_536>();
}

impl Policy for Profile {
    const CONNECT_DEADLINE: Positive = Positive::from_secs::<2>();
    const IDLE_WINDOW: Positive = Positive::from_secs::<2>();
    const SEND_DEADLINE: Positive = Positive::from_secs::<2>();
}

pub struct Lifetime<'test> {
    pub(crate) ready: LocalGateRef<'test>,
    pub(crate) events: &'test Trace<Event, 16>,
}

#[derive(Debug)]
pub enum Event {
    Connected(Option<Option<Duration>>),
    Quarantined(u32),
    Closed(Reason),
    Flush { ready: u32, empty: bool },
}

impl<'d> app::Prepare<'d, (), Shared> for &Case<Lifetime<'_>> {
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let ready = self.state.ready.hits();
        let empty = out.queue.is_empty();
        if ready == 0 || !empty {
            self.state.events.record(Event::Flush { ready, empty });
        }
    }
}

impl client::Retire for Case<Lifetime<'_>> {
    type Payload = Shared;
    type Mode = request::Disabled;

    fn retired(&self, reason: &Reason) {
        self.state.events.record(Event::Closed(*reason));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for Case<Lifetime<'_>> {
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, _) = opened.into_parts();
        let now = driver.driver_ref().clock().now();
        self.state.events.record(Event::Connected(
            lifetime.expires_at().map(|at| at.try_left(now)),
        ));
        self.state.ready.hit();
    }
}

impl client::Input for Lifetime<'_> {
    type Observation = ();

    fn quarantine(&self, _: Reason, _: &client::Report) {
        self.events.record(Event::Quarantined(self.ready.hits()));
    }
}
