use std::{cell::Cell, convert::Infallible, net::SocketAddr, rc::Rc, time::Duration};

use dope_core::{
    driver::{self, route::KeyTag, schedule::ready},
    io::socket::{self, option},
};
use dope_manifold::{
    app::{env::Bundle, receive},
    client::{
        app::{self, connect::Full, failure::Observed, request, resume},
        attempt,
        close::{self, Reason},
        conn,
        session::{self, ingress, response::work},
    },
    network::{connection::egress, wire},
};
use dope_net::Transport;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::cell::region,
    buffer::{resident, storage::Shared},
};

use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        connect::{self, open::DeferredWire},
        error,
    },
};

pub struct Addr {
    pub(crate) socket: SocketAddr,
    pub(crate) resolves: Rc<Cell<usize>>,
}

pub struct Net;

impl From<&Addr> for socket::Inet {
    fn from(addr: &Addr) -> Self {
        addr.resolves.set(addr.resolves.get() + 1);
        Self::from(&addr.socket)
    }
}

impl Transport for Net {
    type Addr = Addr;
    type Prepared = socket::Inet;
    type StreamConfig = ();

    fn options(_: Self::StreamConfig) -> option::Set {
        option::Set::default()
    }
}

pub struct State<'test> {
    pub(crate) audit: Rc<Report>,
    pub(crate) codec: codec::Pending,
    pub(crate) ready: LocalGateRef<'test>,
    pub(crate) peers: &'test Trace<socket::Addr, 4>,
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Application<'w, 'd, W> for State<'_> {
    type ConnState = ();
    type Continuation = resume::Retained;
    type Receipt = ();
    type Connect = Full;
    type Failure = Observed;
    type Send = Shared;
    type Requests = request::Disabled;

    fn flush(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: ready::Target<'d>,
        queue: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
        _: session::Input,
        _: &W::Connection<'w, KeyTag<0>>,
    ) {
        let ready = self.ready.hits();
        let empty = queue.is_empty();
        if ready != 1 || !empty {
            self.audit
                .faults
                .record(connect::Error::Flush { ready, empty }.into());
        }
    }

    fn sent(
        &mut self,
        _: conn::Id<'d, KeyTag<0>>,
        _: egress::Pending,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        self.audit.record_sent();
    }

    fn cancel(
        &mut self,
        payload: o3::mem::slot::Occupied<'_, Shared>,
        _: &mut region::Token<region::Identity<'d, 1>>,
    ) {
        drop(payload);
        self.audit.cancelled();
    }

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: &impl close::Request,
        _: ready::Target<'d>,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Receive(error));
    }

    fn quarantine(
        &self,
        _: conn::Id<'d, KeyTag<0>>,
        _: &mut (),
        _: Reason,
        _: &mut (
            region::Token<region::Identity<'d>>,
            region::Token<region::Identity<'d, 1>>,
        ),
    ) {
        let ready = self.ready.hits();
        if ready != 1 {
            self.audit
                .faults
                .record(connect::Error::Quarantine(ready).into());
        }
    }

    fn disconnect(
        &mut self,
        _: conn::Retired<'d, KeyTag<0>, Self>,
        _: &mut (),
        _: &Reason,
        _: &mut Option<conn::Transmit>,
        _: &mut driver::Local<'d>,
    ) {
        let ready = self.ready.hits();
        let peers = self.peers.values().map(|peers| peers.len());
        if ready != 1 || !matches!(peers, Ok(1)) {
            self.audit
                .faults
                .record(connect::Error::Disconnect { ready, peers }.into());
        }
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Connected<'w, 'd, W> for State<'_> {
    fn connect(
        &mut self,
        activation: conn::Activation<'_, 'd, KeyTag<0>>,
        _: &mut (),
        _: &conn::Closing,
        _: egress::Queue<'_, 'd, Shared>,
        _: &mut driver::Local<'d>,
    ) {
        let (_, peer, _, _) = activation.into_parts();
        self.peers.record(peer.into());
        self.ready.hit();
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Failed<'w, 'd, W> for State<'_> {
    fn failed(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: attempt::ConnectFault,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Connect(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> app::Exhausted<'w, 'd, W> for State<'_> {
    fn exhaust(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        cause: dope_manifold::client::open::Exhaustion,
        _: &mut driver::Local<'d>,
    ) {
        self.audit.faults.record(error::Error::Exhaust(cause));
    }
}

impl<'w, 'd: 'w, W: wire::Spec + 'd> session::Parser<'w, 'd, W> for State<'_> {
    type Codec = codec::Pending;
    type Pending = Infallible;

    fn codec(&self) -> &Self::Codec {
        &self.codec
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
        if !input.next(work, false)? {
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
            close.request(close::Directive::reconnect(Reason::Protocol));
        }
        input.clear(&self.codec);
        Ok(true)
    }
}

pub fn deferred_revision<R: dope_manifold::service::sync::Policy>(previous: Option<SocketAddr>) {
    use crate::common::{
        manifold::client::{
            Configure as _,
            finish::close::members::{Notice, Source, Watch},
        },
        manifold::root::Until,
    };
    use dope_core::driver::route::Id;
    use dope_manifold::{
        network::client::topology::plan::{Plan, Spec},
        service::{Endpoint, Revision, Snapshot, bindings::failures, health::Domain},
        timing::Balanced,
    };
    use dope_net::tcp::Tcp;
    use dope_test::{
        alloc::Tracker,
        harness::{
            peer::TcpAcceptor,
            signals::{Gate, LocalGate},
        },
        reclaim::Reports,
    };

    let listener =
        TcpAcceptor::bind((std::net::Ipv4Addr::LOCALHOST, 0).into()).expect("deferred listener");
    let address = listener.local_addr().expect("listener address");
    let pending = Rc::new(Cell::new(Some(Snapshot::from_one(
        Revision::new(1),
        Endpoint::new(10, previous.unwrap_or(address)),
    ))));
    let changes = Rc::new(Trace::new());
    let ready = LocalGate::new();
    let peers = Trace::new();
    let wire = DeferredWire::default();
    let audit = Rc::new(Report::default());
    wire.state.first.set(false);
    wire.state.blocked.set(true);
    let plan = Plan::<KeyTag<0>, 1>::new(
        1,
        Spec::new(Duration::from_secs(2), Duration::from_secs(2)).expect("retry bounds"),
    )
    .expect("one connection");
    let config = plan.configured().expect("deferred connector resources");
    let mut reports = Reports::<_>::new(config, [Id::fixed::<0>()]);
    dope_test::run_with(config, (), (), &mut reports, |(), _, core| {
        let state = State {
            audit: Rc::clone(&audit),
            codec: codec::Pending,
            ready: ready.handle(),
            peers: &peers,
        };
        let hash = dope_runtime::random::HashState::new(core.driver(), Domain::DEFAULT);
        let prepared = plan
            .bind(wire.clone(), hash)
            .prepare_discovery::<_, _, _, R, _, Bundle<Tcp, DeferredWire, Balanced>, 1>(
                ingress::Plan::none(),
                failures::Root,
                state,
                core.driver(),
            )
            .expect("install deferred connector");
        let now = core.driver().driver_ref().clock().now();
        let source = Source {
            pending: pending.clone(),
            failures: Gate::new(),
        };
        let watch = Watch(changes.clone());
        let (host, allocs) = Tracker::counts(|| prepared.discover(source, watch, now));
        assert_eq!(allocs, [0, 0], "attach admitted discovery storage");
        let result = core.with_at_for(
                host,
                now.into(),
                Duration::from_secs(2),
                |app| {
                    app.drive_at_for(
                        now.into(),
                        Duration::from_secs(2),
                        Until(|| wire.opens() != 0),
                    )
                    .expect("selected epoch is deferred");
                    let snapshot = match previous {
                        Some(_) => Snapshot::from_one(
                            Revision::new(2),
                            Endpoint::new(10, address),
                        ),
                        None => Snapshot::empty(Revision::new(2)),
                    };
                    pending.set(Some(snapshot));
                    let next = now.clamp_add(Duration::from_millis(1));
                    app.drive_at_for(
                        next,
                        Duration::from_secs(2),
                        Until(|| {
                            wire.opens() >= 2
                                && changes.values().expect("discovery observations").iter().any(
                                    |notice| matches!(notice, Notice::Reconciled(rev, _) if *rev == Revision::new(2)),
                                )
                        }),
                    )
                    .expect("apply revised discovery");
                    assert_eq!(ready.handle().hits(), 0);
                    wire.state.blocked.set(false);
                    let retry = now.clamp_add(Duration::from_millis(3));
                    app.drive_at_for(
                        retry,
                        Duration::from_secs(2),
                        Until(|| ready.handle().hits() == 1),
                    )
                    .expect("revised epoch connects");
                },
            );
        assert!(result.is_ok(), "deferred application teardown");
    });
    audit.checked((0, 0));
    assert_eq!(ready.handle().hits(), 1);
    assert!(
        matches!(reports.events(), Ok(events) if events.is_empty()),
        "deferred attempt is finalized"
    );
    assert!(
        peers
            .values()
            .expect("recorded observations")
            .iter()
            .copied()
            .map(|peer| peer.into_std().expect("TCP peer address"))
            .eq([address])
    );
}
