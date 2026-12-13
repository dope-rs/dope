use crate::common::scenario::case::attempt::settle;
use dope_manifold::network::conn::egress::metadata::Queue;
use std::{
    cell::Cell,
    time::{Duration, Instant},
};

use crate::common::manifold::client::{self, Case, connect::open::First};
use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::socket,
};
use dope_manifold::{
    client::{
        app::{self, request},
        attempt::{self, queue::mailbox},
        close::Reason,
        conn::{self, open::Exhaustion},
        deadline, session,
    },
    network::wire::{self, failure, open},
    service::bindings::failures::start,
};
use dope_net::tcp::Tcp;
use dope_test::harness::signals::{Gate, LocalGateRef, Progress as _};
use o3::{
    base::{cell::region, time::Positive},
    buffer::storage::Shared,
};

pub const MAX: usize = 1;
pub const IDLE_TIMEOUT: Positive = Positive::from_millis::<150>();
pub const REDIAL_BACKOFF: Duration = Duration::from_millis(20);

#[derive(Debug)]
pub enum Error {
    Flush { connected: u32, empty: bool },
    Quarantine(u32),
    Disconnected(u32),
}

pub struct Probe<'test, F, R> {
    pub(crate) timeout: Option<Positive>,
    pub(crate) peer: F,
    pub(crate) gate: LocalGateRef<'test>,
    pub(crate) start: Instant,
    pub(crate) redial: &'test Cell<Option<Duration>>,
    pub(crate) rejected: R,
    pub(crate) expired: Option<&'test Gate>,
}

impl<'d, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R> app::Prepare<'d, (), Shared>
    for &Case<Probe<'_, F, R>>
{
    fn prepare(self, out: app::Output<'_, 'd, (), Shared>) {
        let conn = self.state.gate.hits();
        let empty = out.queue.is_empty();
        if conn == 0 || !empty {
            self.audit.faults.record(client::Error::Probe(Error::Flush {
                connected: conn,
                empty,
            }));
        }
    }
}

impl<F, R> client::Retire for Case<Probe<'_, F, R>> {
    type Payload = Shared;
    type Mode = request::Disabled;

    fn retired(&self, _: &Reason) {
        if self.state.gate.hits() == 0 {
            self.audit
                .faults
                .record(client::Error::Probe(Error::Disconnected(0)));
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R>
    app::Connected<'w, 'd, W> for Case<Probe<'_, F, R>>
{
    fn connect(
        &mut self,
        opened: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, _, ready) = opened.into_parts();
        (self.state.peer)(peer, ready);
        self.state.gate.hit();
        if self.state.gate.hits() == 2 {
            self.state.redial.set(Some(self.state.start.elapsed()));
        }
    }
}

impl<'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R: Fn()>
    start::Sink<'w, 'd, First, KeyTag<0>, failure::Possible> for Case<Probe<'_, F, R>>
{
    fn fail(
        &self,
        _: attempt::Completion<'_, 'd>,
        _: open::Error<'w, First>,
        _: &mut driver::Local<'d>,
    ) {
        (self.state.rejected)();
    }
}

impl<'d, F, R> session::Observation<'d, Self, ()> for Case<Probe<'_, F, R>> {
    type Receipt = ();

    fn inbound(
        app: &Self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &(),
        _: Positive,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Inbound {
        app.state
            .timeout
            .map_or(app::Inbound::Quiescent, app::Inbound::Awaiting)
    }
}

impl<F, R> client::Input for Probe<'_, F, R> {
    type Observation = Case<Self>;

    fn quarantine(&self, reason: Reason, audit: &client::Report) {
        if let Some(expired) = self.expired
            && matches!(reason, Reason::Timeout(deadline::Kind::Inbound))
        {
            expired.hit();
        }
        if self.gate.hits() == 0 {
            audit
                .faults
                .record(client::Error::Probe(Error::Quarantine(0)));
        }
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R>
    app::Connected<'w, 'd, First, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>>
    for Case<Probe<'_, F, R>>
{
    fn connect(
        &mut self,
        opened: conn::Activation<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        _: &mut (),
        _: &conn::Closing,
        _: Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (done, peer, _, ready) = opened.into_parts();
        settle(done, &self.audit.faults);
        (self.state.peer)(peer, ready);
        self.state.gate.hit();
        if self.state.gate.hits() == 2 {
            self.state.redial.set(Some(self.state.start.elapsed()));
        }
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R>
    app::Failed<'w, 'd, First, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>>
    for Case<Probe<'_, F, R>>
{
    fn failed(
        &mut self,
        done: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        settle(done, &self.audit.faults);
        self.audit.faults.record(client::Error::Connect(cause));
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R>
    app::Exhausted<'w, 'd, First, KeyTag<0>, &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>>
    for Case<Probe<'_, F, R>>
{
    fn exhaust(
        &mut self,
        done: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        cause: Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        settle(done, &self.audit.faults);
        self.audit.faults.record(client::Error::Exhaust(cause));
    }
}

impl<'source, 'w, 'd: 'w, F: for<'peer> Fn(socket::View<'peer>, ready::Target<'d>), R: Fn()>
    start::Sink<
        'w,
        'd,
        First,
        KeyTag<0>,
        failure::Possible,
        &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
    > for Case<Probe<'_, F, R>>
{
    fn fail(
        &self,
        done: attempt::Completion<
            '_,
            'd,
            KeyTag<0>,
            &'source mailbox::Domain<'d, Tcp, u64, (), KeyTag<0>>,
        >,
        _: open::Error<'w, First>,
        _: &mut driver::Local<'d>,
    ) {
        settle(done, &self.audit.faults);
        (self.state.rejected)();
    }
}
