use crate::common::scenario::RuntimeCase as _;
pub mod common;

use crate::common::manifold::client::assert_reclaimed;

use std::{cell::Cell, net::Ipv4Addr, rc::Rc, time::Duration};

use dope_core::driver::{
    route::{Id, KeyTag},
};
use dope_manifold::{
    app::{Host, env::Bundle},
    client::session::{Setup, ingress},
    network::client::topology::plan::{Plan, Spec},
    service::{Endpoint, Revision, Snapshot, health::Domain, sync::Preserve},
};
use dope_manifold::network::connection::egress;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::domain::Local;
use dope_runtime::executor::session::Completion;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::depot::{
    array::{self, Len},
    queue::pool::fair,
};

use crate::common::{
    contract::Report,
    manifold::{
        client::send::{
            lane::{self, Signals},
            profile,
            requests::{self, Requests},
        },
        wire::Negotiated,
    },
    scenario::{
        Runtime,
        case::{Connector, PendingSession},
    },
};

#[test]
fn release_wakes_request() {
    let acceptor = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind peers");
    let address = acceptor.local_addr().expect("peer address");
    let mut peers: Option<[peer::Stream<'static>; 2]> = None;
    let signals = Signals::default();
    let audit = Rc::new(Report::default());
    let scenario_connector =
        Connector::<2>::new(address, Duration::from_secs(1), Duration::from_secs(1))
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 1>()));
    let scenario_application = PendingSession::<_, 5>::new(lane::Lane {
        audit: audit.clone(),
        pending: [const { Cell::new(None) }; 3],
        signals: signals.clone(),
        abort: Cell::new(false),
    });
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Negotiated, profile::Slow>>()
        .expect("prepare actual client layout");

    scenario_runtime.run(
        <KeyTag<0> as dope_core::driver::route::Tag>::ROUTE,
        dope_test::scope::Run::new(|_, mut session| {
            let mut scenario_completion = dope_runtime::executor::session::Completion::new();
            let scenario_host =
                Connector::build::<KeyTag<0>, _, Bundle<Tcp, Negotiated, profile::Slow>>(
                    scenario_plan,
                    scenario_catalog,
                    scenario_application,
                    &mut session.driver(),
                )
                .expect("native preparation");
            session
                .with_quiesce(
                    &mut scenario_completion,
                    scenario_host,
                    std::time::Duration::from_secs(2),
                    |mut case| {
                        assert_eq!(
                            case.try_wait(&signals.conn, 2).expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            case.try_wait(&signals.moved, 1).expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(signals.moved.hits(), 1);
                        let peers = peers.insert(std::array::from_fn(|_| {
                            acceptor
                                .accept_for(GUARD)
                                .expect("accept peer")
                                .expect("connected peer")
                        }));
                        for peer in peers.iter() {
                            peer.set_nodelay(true).expect("TCP_NODELAY");
                            peer.read_wait(Some(GUARD)).expect("read deadline");
                            peer.write_wait(Some(GUARD)).expect("write deadline");
                            peer.write_all(b"negotiate").expect("negotiate parked wire");
                        }
                        assert_eq!(
                            case.try_wait(&signals.negotiated, 2)
                                .expect("negotiation wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            case.try_wait(&signals.moved, 2).expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            case.try_wait(&signals.sent, 2).expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        for peer in peers.iter() {
                            let mut byte = [0; 1];
                            peer.read_exact(&mut byte).expect("read request");
                            assert_eq!(byte, *b"x");
                        }
                    },
                )
                .expect("application lifecycle")
        }),
    );
    audit.no_faults();
    assert_eq!(signals.moved.hits(), 2);
    assert_eq!(signals.sent.hits(), 2);
}

#[test]
fn close_relays_capacity() {
    let acceptor = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind peers");
    let address = acceptor.local_addr().expect("peer address");
    let mut peers: Option<[peer::Stream<'static>; 3]> = None;
    let signals = Signals::default();
    let audit = Rc::new(Report::default());
    let scenario_connector =
        Connector::<3>::new(address, Duration::from_secs(1), Duration::from_secs(1))
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 1>()));
    let scenario_application = PendingSession::<_, 5>::new(lane::Lane {
        audit: audit.clone(),
        pending: [const { Cell::new(None) }; 3],
        signals: signals.clone(),
        abort: Cell::new(true),
    });
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Negotiated, profile::Slow>>()
        .expect("prepare actual client layout");

    scenario_runtime.run(
    <KeyTag<0> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, mut session| {
        let mut scenario_completion = dope_runtime::executor::session::Completion::new();
let scenario_host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Negotiated, profile::Slow>>(
    scenario_plan, scenario_catalog, scenario_application, &mut session.driver(),
).expect("native preparation");
        session.with_quiesce(
            &mut scenario_completion, scenario_host,
            std::time::Duration::from_secs(2),
            |mut case| {
        assert_eq!(
            case.try_wait(&signals.conn, 3).expect("progress wait"),
            fibers::Wait::Reached
        );
        assert_eq!(
            case.try_wait(&signals.closed, 1).expect("progress wait"),
            fibers::Wait::Reached
        );
        assert_eq!(signals.moved.hits(), 1);
        let peers = peers.insert(std::array::from_fn(|_| {
            acceptor
                .accept_for(GUARD)
                .expect("accept peer")
                .expect("connected peer")
        }));
        for peer in peers.iter() {
            peer.set_nodelay(true).expect("TCP_NODELAY");
            peer.read_wait(Some(GUARD)).expect("read deadline");
            peer.write_wait(Some(GUARD)).expect("write deadline");
            if let Err(error) = peer.write_all(b"open") {
                assert!(
                    matches!(error, peer::Error::Syscall(error) if error.is_reset() || error.is_pipe()),
                    "unexpected open failure: {error:?}"
                );
            }
        }
        assert_eq!(
            case.try_wait(&signals.moved, 2).expect("progress wait"),
            fibers::Wait::Reached
        );
        assert_eq!(
            case.try_wait(&signals.sent, 2).expect("progress wait"),
            fibers::Wait::Reached
        );
        let mut count = 0;
        for peer in peers.iter() {
            let mut byte = [0; 1];
            match peer.read_exact(&mut byte) {
                Ok(()) => {
                    assert_eq!(byte, *b"x");
                    count += 1;
                }
                Err(error) => {
                    assert!(
                        matches!(error, peer::Error::UnexpectedEof)
                            || matches!(error, peer::Error::Syscall(error) if error.is_reset() || error.is_pipe()),
                        "unexpected read failure: {error:?}"
                    );
                }
            }
        }
        assert_eq!(count, 2);
    },
        ).expect("application lifecycle")

    }),
);
    audit.no_faults();
    assert_eq!(signals.moved.hits(), 2);
    assert_eq!(signals.sent.hits(), 2);
}

#[test]
fn credit_grants_source() {
    let mut finish = Completion::new();
    let acceptors: [_; 4] = std::array::from_fn(|_| {
        peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind peer")
    });
    let addresses = acceptors
        .each_ref()
        .map(|acceptor| acceptor.local_addr().expect("peer address"));
    let mut peers: Option<[peer::Stream<'static>; 4]> = None;
    let conn = Gate::new();
    let moved = Gate::new();
    let order = Rc::new(Trace::new());
    let admitted = Rc::new(Trace::new());
    let next = Rc::new(Cell::new(0));
    let sent = Gate::new();
    let settled = Gate::new();
    let audit = Rc::new(Report::default());
    let plan = Plan::<KeyTag<0>, 4>::new(
        4,
        Spec::new(Duration::from_secs(1), Duration::from_secs(1))
            .expect("retry bounds")
            .with_egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<3, 10>())),
    )
    .expect("client layout");
    let runtime =
        Runtime::try_for_plan::<profile::Slow, _>(&plan).expect("prepare actual client layout");
    let mut reclaim1 = Reports::<_>::new(runtime.config(), [Id::fixed::<0>()]);

    dope_test::scope::Driver::new(runtime.config()).run(
        (),
        dope_test::scope::Run::new(|_, mut runtime| {
            let setup = Setup::new(
                PendingSession::<_, 5>::new(requests::Lane {
                    audit: audit.clone(),
                    requests: Requests {
                        pending: fair::Lanes::try_new(
                            fair::Plan::new(4, 4).expect("request lanes"),
                            &runtime.driver().regions().0,
                        )
                        .expect("source storage"),
                        assigned: Default::default(),
                        peers: [None; 4],
                        next: next.clone(),
                        order: order.clone(),
                        admitted: admitted.clone(),
                    },
                    conn: conn.clone(),
                    moved: moved.clone(),
                    sent: sent.clone(),
                    settled: settled.clone(),
                }),
                ingress::Plan::none(),
            );
            let snapshot = Snapshot::from_vec(
                Revision::new(1),
                array::Vec::from_fn(Len::exact::<4>(), |slot| {
                    let address = addresses[slot.index()];
                    Endpoint::new(address, address)
                }),
            );
            let hash = dope_runtime::random::HashState::new(&runtime.driver(), Domain::for_id(0));
            {
                let pool = plan
                    .bind(Local::new(()), hash)
                    .prepare::<_, _, Preserve, _, Bundle<Tcp, Negotiated, profile::Slow>, 4>(
                        setup,
                        snapshot,
                        &mut runtime.driver(),
                    )
                    .expect("install client");

                runtime.with_quiesce(
                    &mut finish,
                    Host::new(pool),
                    Duration::from_secs(2),
                    |mut app| {
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &conn, 4)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &moved, 2)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            &*order.values().expect("request order"),
                            &[5, 5],
                            "resident credit admits exactly two 5-byte requests"
                        );
                        assert_eq!(settled.hits(), 0);
                        let peers = peers.insert(std::array::from_fn(|index| {
                            acceptors[index]
                                .accept_for(GUARD)
                                .expect("accept peer")
                                .expect("connected peer")
                        }));
                        for peer in peers.iter() {
                            peer.set_nodelay(true).expect("TCP_NODELAY");
                            peer.read_wait(Some(GUARD)).expect("read deadline");
                            peer.write_wait(Some(GUARD)).expect("write deadline");
                        }
                        let peer = |address| {
                            &peers[addresses
                                .iter()
                                .position(|expected| *expected == address)
                                .expect("connected endpoint")]
                        };
                        let first = admitted.values().expect("admitted requests")[0].0;
                        let second = admitted.values().expect("admitted requests")[1].0;
                        peer(first)
                            .write_all(b"open")
                            .expect("establish parked wire");
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &moved, 3)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            &*order.values().expect("request order"),
                            &[5, 5, 5],
                            "one freed 5 cannot admit the 8-byte request"
                        );
                        assert_eq!(settled.hits(), 1);
                        let third = admitted.values().expect("admitted requests")[2].0;
                        for address in [second, third] {
                            peer(address)
                                .write_all(b"open")
                                .expect("establish parked wire");
                        }
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &moved, 4)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        assert_eq!(
                            &*order.values().expect("request order"),
                            &[5, 5, 5, 8],
                            "the 8-byte request is granted last"
                        );
                        let fourth = admitted.values().expect("admitted requests")[3].0;
                        peer(fourth)
                            .write_all(b"open")
                            .expect("establish parked wire");
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &sent, 4)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                        for (&(address, marker), &length) in admitted
                            .values()
                            .expect("admitted requests")
                            .iter()
                            .zip(order.values().expect("request order").iter())
                        {
                            let mut bytes = [0; 8];
                            let bytes = &mut bytes[..length];
                            peer(address).read_exact(bytes).expect("read request");
                            assert!(bytes.iter().all(|byte| *byte == marker));
                        }
                    },
                )
            }
            .expect("client teardown");
        }),
        |event| reclaim1.push(event),
        crate::common::scenario::case::checked,
    );
    assert_reclaimed(&reclaim1);
    audit.no_faults();
    assert_eq!(audit.cancelled.get(), Some(0));
    assert_eq!(next.get(), 4);
    assert_eq!(moved.hits(), 4);
    assert_eq!(sent.hits(), 4);
    assert_eq!(settled.hits(), 4);
    assert_eq!(admitted.values().expect("admitted requests").len(), 4);
}
