use std::{cell::Cell, convert::Infallible, task::Poll};

use dope_core::{
    Errno, driver,
    driver::{route::KeyTag, schedule::app::Work, schedule::ready},
};
use dope_manifold::{
    app::receive,
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt, close, conn, open as opening,
        session::{self, response::work},
    },
    network::{
        connection::{egress, event},
        wire,
    },
};
use dope_test::harness::{
    observe::Trace,
    signals::{Gate, Progress},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
};

use crate::common::{
    contract::{codec, codec::errors},
    manifold::client::error::Error,
};

pub struct Probe<'d> {
    pub(crate) eof: Gate,
    pub(crate) release: Gate,
    pub(crate) closed: Gate,
    connection: Cell<Option<conn::Id<'d, KeyTag<0>>>>,
    target: Cell<Option<ready::Target<'d>>>,
    failure: region::Value<region::Identity<'d, 1>, Option<conn::Transmit>>,
    offered: Cell<u32>,
    quarantined: Cell<u32>,
    cleared: Cell<u32>,
    errors: Trace<Error, 1>,
}

impl<'d> Probe<'d> {
    fn new(token: &region::Token<region::Identity<'d, 1>>) -> Self {
        Self {
            eof: Gate::default(),
            release: Gate::default(),
            closed: Gate::default(),
            connection: Cell::new(None),
            target: Cell::new(None),
            failure: token.bind(None),
            offered: Cell::new(0),
            quarantined: Cell::new(0),
            cleared: Cell::new(0),
            errors: Trace::default(),
        }
    }

    pub fn send(&self) {
        self.release.hit();
        self.target
            .get()
            .expect("connected readiness target")
            .wake();
    }

    pub fn check<const REPORT: bool>(&self, token: &region::Token<region::Identity<'d, 1>>) {
        let errors = self.errors.values().expect("callback observations");
        assert!(errors.is_empty(), "{errors:?}");
        assert_eq!(self.offered.get(), u32::from(REPORT));
        assert_eq!(self.quarantined.get(), 1);
        assert_eq!(self.cleared.get(), 3, "retirement retries then waits");
        assert_eq!(self.closed.hits(), 1);
        check_failure(token.borrow(&self.failure).expect("exact send failure"));
    }
}

impl Progress for Probe<'_> {
    fn hits(&self) -> u32 {
        u32::from(self.connection.get().is_some())
    }
}

fn check_failure(failure: conn::Transmit) {
    assert!(
        matches!(failure,
            conn::Transmit::Io(event::SendFailure::Queued(error))
                if error.is_pipe() || error.is_reset()
        ),
        "unexpected native send failure: {failure:?}",
    );
}

struct Logic<'a, 'd, const TAKE: bool, const REPORT: bool> {
    probe: &'a Probe<'d>,
    pending: Option<Shared>,
    sent: bool,
    drain_checks: Cell<u8>,
}

impl<'a, 'd, const TAKE: bool, const REPORT: bool> Logic<'a, 'd, TAKE, REPORT> {
    fn new(probe: &'a Probe<'d>) -> Self {
        Self {
            probe,
            pending: Some(Shared::try_copy(b"x").expect("send payload")),
            sent: false,
            drain_checks: Cell::new(0),
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool>
    app::Application<'w, 'd, W> for Logic<'_, 'd, TAKE, REPORT>
{
    type Connect = Full;
    type ConnState = Option<ready::Target<'d>>;
    type Continuation = resume::Retained;
    type Failure = Observed;
    type Receipt = ();
    type Requests = request::Disabled;
    type Send = Shared;

    fn quiesce(&self, id: conn::Id<'d, KeyTag<0>>, _: &mut driver::Local<'d>) -> Poll<()> {
        if REPORT {
            return Poll::Ready(());
        }
        assert_eq!(self.probe.connection.get(), Some(id));
        let checks = &self.drain_checks;
        checks.set(checks.get() + 1);
        if checks.get() == 1 {
            Poll::Pending
        } else {
            Poll::Ready(())
        }
    }

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: ready::Target<'d>,
        sink: egress::Queue<'_, 'd, Shared>,
        driver: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        if self.probe.eof.hits() == 0 || self.probe.release.hits() == 0 {
            return;
        }
        let Some(payload) = self.pending.take() else {
            return;
        };
        assert!(matches!(
            sink.try_enqueue(driver.region_token(), payload),
            Ok(())
        ));
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        pending: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        assert!(matches!(pending, egress::Pending::Absent));
        self.sent = true;
    }

    fn eof(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &mut Self::ConnState,
        _: &conn::Closing,
        _: receive::End,
    ) -> bool {
        let target = self.probe.target.get().expect("connected readiness target");
        *state = Some(target);
        self.probe.eof.hit();
        target.wake();
        true
    }

    fn transmit_failed(
        &self,
        id: conn::Id<'d, KeyTag<0>>,
        failure: conn::Transmit,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) -> Option<conn::Transmit> {
        if !REPORT {
            return Some(failure);
        }
        let probe = self.probe;
        assert_eq!(probe.connection.get(), Some(id));
        assert_eq!(
            probe.quarantined.get(),
            0,
            "exact error arrives before quarantine",
        );
        assert_eq!(probe.offered.replace(1), 0);
        check_failure(failure);
        assert!(
            regions
                .1
                .borrow_mut(&probe.failure)
                .replace(failure)
                .is_none()
        );
        (!TAKE).then_some(failure)
    }

    fn io_fail(
        &mut self,
        error: Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.probe.errors.record(Error::Receive(error));
    }

    fn quarantine(
        &self,
        id: conn::Id<'d, KeyTag<0>>,
        _: &mut Self::ConnState,
        reason: close::Reason,
        regions: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let probe = self.probe;
        assert_eq!(
            probe.connection.get(),
            Some(id),
            "exact connection generation"
        );
        assert_eq!(reason, close::Reason::Transport);
        assert_eq!(probe.quarantined.replace(1), 0);
        assert_eq!(
            probe.offered.get(),
            u32::from(REPORT),
            "offer precedes quarantine"
        );
        assert_eq!(regions.1.borrow(&probe.failure).is_some(), REPORT);
    }

    fn clear_recv(
        &self,
        id: conn::Id<'d, KeyTag<0>>,
        _: close::Reason,
        _: Work<'_, 'd>,
        _: &mut driver::Local<'d>,
    ) -> egress::Cleared {
        let probe = self.probe;
        assert_eq!(probe.connection.get(), Some(id));
        assert_eq!(probe.quarantined.get(), 1);
        let cleared = probe.cleared.get();
        probe.cleared.set(cleared + 1);
        match cleared {
            0 => egress::Cleared::Retry,
            1 => {
                probe
                    .target
                    .get()
                    .expect("retirement readiness target")
                    .wake();
                egress::Cleared::Waiting
            }
            _ => egress::Cleared::Done,
        }
    }

    fn fence(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        state: &Self::ConnState,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> app::Fence {
        if let (Some(target), false) = (state, self.sent) {
            target.wake();
            app::Fence::Pending
        } else {
            app::Fence::Ready
        }
    }

    fn policy(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &Self::ConnState,
        _: close::Reason,
        _: &mut region::Token<region::Identity<'d>>,
    ) -> close::Policy {
        close::Policy::Permanent
    }

    fn disconnect(
        &mut self,
        proof: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut Self::ConnState,
        reason: &close::Reason,
        transmit: &mut Option<conn::Transmit>,
        driver: &mut driver::Local<'d>,
    ) {
        if !REPORT {
            assert_eq!(self.drain_checks.get(), 2);
        }
        let probe = self.probe;
        assert_eq!(probe.connection.get(), Some(proof.connection()));
        assert_eq!(*reason, close::Reason::Transport);
        assert_eq!(probe.cleared.get(), 3);
        if REPORT && TAKE {
            assert!(transmit.is_none(), "callback already owns the diagnostic");
            assert_eq!(
                probe.offered.get(),
                1,
                "retry does not reoffer a consumed cause"
            );
        } else {
            let failure = transmit
                .take()
                .expect("default lifecycle retains the diagnostic");
            check_failure(failure);
            assert_eq!(
                driver
                    .state_token()
                    .borrow_mut(&probe.failure)
                    .replace(failure),
                REPORT.then_some(failure)
            );
        }
        assert_eq!(probe.closed.hits(), 0);
        probe.closed.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool> app::Connected<'w, 'd, W>
    for Logic<'_, 'd, TAKE, REPORT>
{
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut Self::ConnState,
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, _, lifetime, ready) = activation.into_parts();
        assert!(
            self.probe
                .connection
                .replace(Some(lifetime.connection()))
                .is_none()
        );
        self.probe.target.set(Some(ready));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool> app::Failed<'w, 'd, W>
    for Logic<'_, 'd, TAKE, REPORT>
{
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.probe.errors.record(Error::Connect(error));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool> app::Exhausted<'w, 'd, W>
    for Logic<'_, 'd, TAKE, REPORT>
{
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        error: opening::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.probe.errors.record(Error::Exhaust(error));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd, const TAKE: bool, const REPORT: bool>
    session::Parser<'w, 'd, W> for Logic<'_, 'd, TAKE, REPORT>
{
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &codec::Pending
    }

    fn decode<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        _: &conn::Closing,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.next(work, true)? {
            return Ok(false);
        }
        let next = input.wait(None);
        input.direct();
        next
    }

    fn decode_eof<A: work::Admission>(
        &mut self,
        input: &mut session::Connection<'w, 'd, KeyTag<0>, Self, W>,
        _: conn::Id<'d, KeyTag<0>>,
        _: &resident::Budget<'d>,
        work: &mut A,
        close: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) -> Result<bool, receive::Failure> {
        if !input.admit(work) {
            return Ok(false);
        }
        if !input.parts().0.as_ref().is_empty() {
            self.probe
                .errors
                .record(Error::Truncated(errors::Truncated));
            close.request(close::Directive::cut_final(close::Reason::Protocol));
        }
        input.clear(&codec::Pending);
        Ok(true)
    }
}

pub fn check_transmit<const TAKE: bool, const REPORT: bool>() {
    use std::{net, time::Duration};

    use dope_core::driver::{route::Id, settings::claim::Needs};
    use dope_manifold::network::wire::Identity;
    use dope_manifold::{
        app::env::Bundle,
        client::session::ingress,
        network::client::topology::plan,
        service::{Endpoint, Revision, Snapshot, bindings::failures, health, sync},
    };
    use dope_net::tcp::Tcp;
    use dope_test::{
        fibers,
        harness::{peer, scenario},
        reclaim::Reports,
    };

    use super::profile;

    let listener =
        peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("reset listener");
    let address = listener.local_addr().expect("listener address");
    let plan = plan::Plan::<KeyTag<0>, 1>::new(
        1,
        plan::Spec::new(Duration::from_secs(1), Duration::from_secs(1)).expect("retry bounds"),
    )
    .expect("client layout");
    let config = Needs::from_tree(&plan)
        .expect("client claims")
        .resolve::<profile::Slow>()
        .expect("client settings");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    dope_test::run_with(config, (), (), &mut reports, |(), _, core| {
        let probe = Probe::new(core.driver().state_token());
        let hash = dope_runtime::random::HashState::new(core.driver(), health::Domain::DEFAULT);
        let peers = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
        let native = plan
            .bind(Identity, hash)
            .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, profile::Slow>, 1>(
                ingress::Plan::none(),
                failures::Root,
                Logic::<TAKE, REPORT>::new(&probe),
                peers,
                core.driver(),
            )
            .expect("client installation");
        core.with_quiesce(native, scenario::TIMEOUT, |app| {
            let connected = fibers::TEST.try_wait(app, &probe, 1);
            assert!(
                matches!(connected, Ok(fibers::Wait::Reached)),
                "connect: {connected:?}; callbacks: {:?}",
                probe.errors.values(),
            );
            let peer = listener
                .accept_for(scenario::TIMEOUT)
                .expect("accept peer")
                .expect("connected peer");
            peer.shutdown(net::Shutdown::Write).expect("receive EOF");
            let eof = fibers::TEST.try_wait(app, &probe.eof, 1);
            assert!(
                matches!(eof, Ok(fibers::Wait::Reached)),
                "EOF: {eof:?}; callbacks: {:?}",
                probe.errors.values(),
            );
            peer::Peer::try_reset(&peer).expect("reset on close");
            drop(peer);
            probe.send();
            let closed = fibers::TEST.try_wait(app, &probe.closed, 1);
            assert!(
                matches!(closed, Ok(fibers::Wait::Reached)),
                "retirement: {closed:?}; callbacks: {:?}",
                probe.errors.values(),
            );
        })
        .expect("client lifecycle");
        probe.check::<REPORT>(core.driver().state_token());
    });
    assert!(reports.events().expect("reclaimed events").is_empty());
}
