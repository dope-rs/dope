use std::{cell::Cell, net::SocketAddr, rc::Rc, time::Duration};

use client::topology::plan;
use dope_core::{
    driver::route::KeyTag,
    io::socket::{self, option},
};
use dope_manifold::{
    app::env::Bundle,
    client::{
        app::{admit::Automatic, connect::Full, failure::Observed, request},
        attempt,
        close::Reason,
        conn,
        session::{
            self, Output, Retirement, Scheduling, Session, Target, app::drain::Ready, turns,
        },
    },
    network::client,
    timing::Throughput,
};
use dope_net::Transport;
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::domain;
use dope_runtime::executor::session::Completion;
use dope_test::harness::{
    observe::Trace,
    signals::{LocalGateRef, Progress as _},
};
use o3::{
    base::{cell::region},
    buffer::storage::Shared,
};
use session::ingress;

use crate::common::scenario::case::PendingSession;
use crate::common::{
    contract::codec,
    manifold::client::{
        Report,
        connect::{self, open::DeferredWire},
        error, },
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

impl<'d> Session<'d> for PendingSession<State<'_>> {
    type Codec = codec::Pending;
    type Connect = Full;
    type Requests = request::Disabled;
    type ConnState = ();
    type Failure = Observed;
    type Receipt = ();
    type Send = Shared;
    fn codec(&self) -> &Self::Codec {
        &self.codec
    }
}

impl<'d> Output<'d> for PendingSession<State<'_>> {
    fn flush<'w, W: dope_manifold::network::wire::Spec + 'w>(
        &mut self,
        context: &mut turns::Context<
            '_,
            'd,
            Self::ConnState,
            Self::Send,
            dope_core::driver::route::KeyTag<0>,
        >,
        _: dope_manifold::client::session::Input,
        _: &W::Connection<'w, dope_core::driver::route::KeyTag<0>>,
    ) {
        let ready = self.ready.hits();
        let empty = context.sink.is_empty();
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

    fn cancel(&mut self, payload: o3::mem::slot::Occupied<'_, Self::Send>, _: &mut region::Token<region::Identity<'d, 1>>) {
        drop(payload);
        self.audit.cancelled();
    }
}

impl<'d> session::Connected<'d> for PendingSession<State<'_>> {
    type Activation = Automatic;

    fn connect(
        &mut self,
        _: attempt::Completion<'_, 'd, KeyTag<0>>,
        peer: socket::Addr,
        _: turns::Startup<'_, 'd, Self::ConnState, Self::Send>,
    ) {
        self.peers.record(peer);
        self.ready.hit();
    }
}

impl AsRef<Report> for State<'_> {
    fn as_ref(&self) -> &Report {
        &self.audit
    }
}

impl<'d> Retirement<'d> for PendingSession<State<'_>> {
    type Drain = Ready;

    fn io_fail(
        &mut self,
        error: dope_core::Errno,
        _: &mut turns::Context<'_, 'd, Self::ConnState, Self::Send>,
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

    fn disconnect(&mut self, _: turns::Retired<'_, 'd, Self::ConnState, KeyTag<0>, Self>) {
        let ready = self.ready.hits();
        let peers = self.peers.values().map(|peers| peers.len());
        if ready != 1 || !matches!(peers, Ok(1)) {
            self.audit
                .faults
                .record(connect::Error::Disconnect { ready, peers }.into());
        }
    }
}

impl<'d> Scheduling<'d> for PendingSession<State<'_>> {}

impl<'d> Target<'d, KeyTag<0>, 1> for PendingSession<State<'_>> {}

pub fn deferred_revision<R: dope_manifold::service::sync::Policy>(previous: Option<SocketAddr>) {
    use crate::common::{
        manifold::client::{
            Configure as _,
            finish::close::members::{Notice, Source, Watch},
        },
        manifold::root::Until,
        scenario::Runtime,
    };
    use dope_core::driver::{ route::Id};
    use dope_manifold::{
        app::Host,
        client::session::Setup,
        network::client::topology::plan::{Plan, Spec},
        service::{Endpoint, Revision, Snapshot, health::Domain},
        timing::Balanced,
    };
    use dope_net::tcp::Tcp;
    use dope_manifold::network::wire::domain::Local;
    use dope_test::{
        alloc::Tracker,
        harness::{
            peer::TcpAcceptor,
            signals::{Gate, LocalGate},
        },
        reclaim::Reports,
    };

    let mut finish = Completion::new();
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
    dope_test::scope::Driver::new(config).run(
    (),
dope_test::scope::Run::new(|_, mut runtime| {
                    let setup = Setup::new(
                        PendingSession::new(State {
                            audit: Rc::clone(&audit),
                            codec: codec::Pending,
                            ready: ready.handle(),
                            peers: &peers,
                        }),
                        ingress::Plan::none(),
                    );
                    let hash = dope_runtime::random::HashState::new(&runtime.driver(), Domain::DEFAULT);
                    {
let prepared = plan.bind(Local::new(wire.clone()), hash).prepare_discovery::<_, _, R, _, Bundle<Tcp, DeferredWire, Balanced>, 1>(
setup,
&mut runtime.driver(),
).expect("install deferred connector");

                            let now = runtime.driver().driver_ref().clock().now();
                            let source = Source { pending: pending.clone(), failures: Gate::new() };
                            let watch = Watch(changes.clone());
                            let (host, allocs) = Tracker::counts(|| prepared.discover::<1, _, _>(source, watch, now));
                            assert_eq!(allocs, [0, 0], "attach admitted discovery storage");
                            let result = runtime.with_at_for(
                                &mut finish,
                                Host::new(host),
                                now.into(),
                                Duration::from_secs(2),
                                |mut app| {
                                    app.drive_for(now.into(), Duration::from_secs(2), Until(|| wire.opens() != 0))
                                        .expect("selected epoch is deferred").into_output();
                                    let snapshot = match previous {
                                        Some(_) => Snapshot::from_one(
                                            Revision::new(2),
                                            Endpoint::new(10, address),
                                        ),
                                        None => Snapshot::empty(Revision::new(2)),
                                    };
                                    pending.set(Some(snapshot));
                                    let next = now.clamp_add(Duration::from_millis(1));
                                    app.drive_for(next, Duration::from_secs(2), Until(|| {
                                        wire.opens() >= 2 && changes.values().expect("discovery observations").iter().any(|notice| {
                                            matches!(notice, Notice::Reconciled(rev, _) if *rev == Revision::new(2))
                                        })
                                    }))
                                        .expect("apply revised discovery").into_output();
                                    assert_eq!(ready.handle().hits(), 0);
                                    wire.state.blocked.set(false);
                                    let retry = now.clamp_add(Duration::from_millis(3));
                                    app.drive_for(retry, Duration::from_secs(2), Until(|| ready.handle().hits() == 1))
                                        .expect("revised epoch connects").into_output();
                                },
                            );
                            assert!(result.is_ok(), "deferred application teardown");

}
                }),
                |event| reports.push(event),
    crate::common::scenario::case::checked,
);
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
