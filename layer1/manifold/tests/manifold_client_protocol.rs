use dope_core::executor::Build as _;
use dope_core::{
    driver::{life::creation, schedule::clock::Deadline},
    executor::session::Session,
};
use std::convert::Infallible;
pub mod common;

use crate::common::manifold::client::assert_reclaimed;

use std::{
    cell::Cell,
    net::{Ipv4Addr, Shutdown},
    rc::Rc,
    time::Duration,
};

use dope_core::driver::route::{Id, KeyTag};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{env::Bundle, receive},
    client::{
        app::{connect::Full, failure::Controlled, request},
        close::Reason,
        session::{self, codec::Codec, ingress},
    },
    network::client::topology::plan,
    service::{Endpoint, Revision, Snapshot, health, sync},
    timing::{Balanced, Throughput},
};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers,
    harness::{
        GUARD, peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::{base::time::Positive, buffer::storage::Shared};

use crate::common::{
    contract::{
        Report,
        codec::{self, errors},
    },
    manifold::{
        client::{
            Configure as _,
            finish::{
                close::{
                    observe::{self, Events},
                    run::{Exhausted, Run},
                },
                half::{AFTER_EOF, Action, Half, Progress, RESPONSE},
            },
            switch::terminal::clean::Clean,
        },
        root::Until,
    },
    scenario::case::Connector,
};

#[test]
fn parser_error_redials() {
    run(
        Run {
            codec: codec::Outbound,
            error: Some(errors::Inbound),
            reason: Reason::Protocol,
        },
        |native| native.expect("native lifecycle"),
    );
}

#[test]
fn capacity_is_typed() {
    run(
        Run {
            codec: Exhausted,
            error: None::<std::convert::Infallible>,
            reason: Reason::Ingress(receive::Failure::ParseCapacity),
        },
        |native| native.expect("native lifecycle"),
    );
}

fn run<C: Codec, E: PartialEq>(
    case: Run<C, E>,
    finish: impl for<'error> FnOnce(Result<(), creation::Cause<'error, &'error Infallible>>),
) where
    for<'d> observe::Session<'d, C, E>: session::Parser<
            'd,
            'd,
            Identity,
            Codec = C,
            ConnState = (),
            Receipt = (),
            Connect = Full,
            Failure = Controlled,
            Requests = request::Disabled,
            Send = Shared,
        >,
{
    let listener = peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let plan = (plan::Plan::<KeyTag<0>, 1, plan::Standard, plan::Local<C::Staging>>::new(
        1,
        plan::Spec::new(Duration::from_millis(10), Duration::from_secs(1))
            .expect("valid retry bounds"),
    ))
    .expect("connector capacity");
    let config = (plan.configured()).expect("configure executor");
    let mut reclaim1 = Reports::<_>::new(config, [Id::fixed::<0>()]);

    ().run(
        config,
        (),
        (),
        &mut reclaim1,
        |(), _, runtime| {
            let target = observe::Session::<C, E>::new(case.codec);
            let events = target.events.clone();
            let errors = target.errors.clone();
            let audit = target.audit.clone();
            let gate = target.gate.clone();
            let backoff =
                dope_runtime::random::HashState::new(runtime.driver(), health::Domain::DEFAULT);
            let set = Snapshot::from_one(Revision::new(1), Endpoint::new(addr, addr));
            {
                let host = plan
                    .bind(Identity, backoff)
                    .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, Balanced>, 16>(
                        ingress::Plan::none(),
                        dope_manifold::service::bindings::failures::Root,
                        target,
                        set,
                        runtime.driver(),
                    )
                    .expect("create connector");

                let result = Session::run_for(runtime, host, Duration::from_secs(2), |app| {
                    assert_eq!(
                        fibers::TEST.try_wait(app, &gate, 1).expect("connect"),
                        fibers::Wait::Reached
                    );
                    let first = listener
                        .accept_for(GUARD)
                        .expect("accept")
                        .expect("connected peer");
                    first.set_nodelay(true).expect("TCP_NODELAY");
                    first.write_wait(Some(GUARD)).expect("write deadline");
                    first.write_all(&[0xff]).expect("protocol-error byte");
                    assert_eq!(
                        fibers::TEST.try_wait(app, &gate, 2).expect("driver wait"),
                        fibers::Wait::Reached
                    );
                    let events = Events::snapshot(&events);
                    assert_eq!(events.closed.len(), 1);
                    assert!((events.closed[0].1) == (case.reason));
                    let old = events.conn[0];
                    let new = events.conn[1];
                    assert!((old.index()) == (new.index()));
                    assert!(old != new);
                    assert_eq!(events.replies, Some(0));
                });
                assert!(result.is_ok(), "application teardown");
            }
            audit.checked((0, 0));
            assert!(&*errors.values().expect("codec observations") == case.error.as_slice());
            let observed = Events::snapshot(&events);
            assert_eq!(gate.hits() as usize, observed.conn.len());
            assert!(observed.replies.is_some(), "reply count overflowed");
            assert!(
                observed.is_ordered(),
                "{:?}",
                (&observed.conn, &observed.closed, &observed.quarantined)
            );
        },
        finish,
    );
    assert_reclaimed(&reclaim1);
}

#[test]
fn retained_eof_send_close() {
    for action in [Action::Send, Action::Close] {
        peer::TcpScript::with(
            |stream| {
                stream.write_all(RESPONSE)?;
                stream.shutdown(Shutdown::Write)?;
                let mut got = Vec::new();
                stream.read_to_end(&mut got)?;
                Ok::<_, peer::Error>(got)
            },
            |peer| {
                let address = peer.addr();

                let conn = Gate::new();
                let closed = Gate::new();
                let received = Rc::new(Cell::new(Vec::new()));
                let parked = Gate::new();
                let release = Gate::new();
                let audit = Rc::new(Report::default());

                let scenario_connector = Connector::<1>::new(
                    address,
                    Duration::from_millis(10),
                    Duration::from_millis(50),
                );
                let scenario_application = Half {
                    action,
                    progress: Progress {
                        eof: false,
                        issued: false,
                        sent: false,
                        parked: parked.clone(),
                        release: release.clone(),
                    },
                    response: match action {
                        Action::Send => Some(Shared::try_copy(AFTER_EOF).expect("EOF response")),
                        Action::Close | Action::Timeout => None,
                    },
                    audit: audit.clone(),

                    conn: conn.clone(),
                    closed: closed.clone(),
                    input: received.clone(),
                };
                let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
                    .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
                    .expect("prepare actual client layout");

                {
                    let mut reports = dope_test::reclaim::Reports::new(
                        scenario_runtime,
                        [<KeyTag<0> as dope_core::driver::route::Tag>::ROUTE],
                    );
                    let output = ().run(
                        scenario_runtime,
                        (),
                        (),
                        &mut reports,
                        |(), _, session| {
                            let scenario_host = Connector::build::<
                                KeyTag<0>,
                                _,
                                Bundle<Tcp, Identity, Throughput>,
                            >(
                                scenario_plan,
                                scenario_catalog,
                                scenario_application,
                                session.driver(),
                            )
                            .expect("native preparation");
                            Session::run_for(
                                session,
                                scenario_host,
                                std::time::Duration::from_secs(2),
                                |case| {
                                    assert_eq!(
                                        dope_test::fibers::TEST
                                            .try_wait(case, &conn, 1)
                                            .expect("progress wait"),
                                        fibers::Wait::Reached
                                    );
                                    assert_eq!(
                                        dope_test::fibers::TEST
                                            .try_wait(case, &parked, 2)
                                            .expect("progress wait"),
                                        fibers::Wait::Reached
                                    );
                                    assert_eq!(closed.hits(), 0);
                                    release.hit();
                                    assert_eq!(
                                        dope_test::fibers::TEST
                                            .try_wait(case, &closed, 1)
                                            .expect("progress wait"),
                                        fibers::Wait::Reached
                                    );
                                },
                            )
                            .expect("application lifecycle")
                        },
                        |native| native.expect("native lifecycle"),
                    );
                    crate::common::manifold::client::assert_reclaimed(&reports);
                    output
                };

                assert_eq!(received.take().as_slice(), RESPONSE);
                audit.checked((usize::from(matches!(action, Action::Send)), 0));
                assert_eq!(conn.hits(), 1);
                assert_eq!(closed.hits(), 1);
                let got = peer.finish().expect("peer finish").expect("peer I/O");
                assert_eq!(
                    got,
                    match action {
                        Action::Send => AFTER_EOF,
                        Action::Close | Action::Timeout => b"",
                    }
                );
            },
        )
        .expect("spawn peer");
    }
}

#[test]
fn held_eof_timeout_closes() {
    peer::TcpScript::with(
        |stream| {
            stream.write_all(b"x")?;
            let mut got = Vec::new();
            stream.read_to_end(&mut got)?;
            Ok::<_, peer::Error>(got)
        },
        |peer| {
            let address = peer.addr();
            let conn = Gate::new();
            let held = Gate::new();
            let closed = Gate::new();
            let input = Rc::new(Cell::new(Vec::new()));
            let audit = Rc::new(Report::default());
            let lifetime = Positive::from_millis::<100>();
            let plan = plan::Plan::<KeyTag<0>, 1>::new(
                1,
                plan::Spec::new(Duration::from_secs(1), Duration::from_secs(1))
                    .expect("valid retry bounds"),
            )
            .expect("connector capacity")
            .with_ttl(lifetime);
            let config = plan.configured().expect("configure executor");
            let mut reclaim = Reports::<_>::new(config, [Id::fixed::<0>()]);

            ().run(
config,
(),
(),
&mut reclaim,
|(), _, runtime| {
                    let setup = Half {
                            action: Action::Timeout,
                            progress: Progress {
                                eof: false,
                                issued: false,
                                sent: false,
                                parked: held.clone(),
                                release: Gate::new(),
                            },
                            response: None,
                            audit: audit.clone(),
                            conn: conn.clone(),
                            closed: closed.clone(),
                            input: input.clone(),
                        };
                    let backoff = dope_runtime::random::HashState::new(runtime.driver(), health::Domain::DEFAULT);
                    let set = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
                    {
let host = plan.bind(Clean::<true>, backoff).prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Clean<true>, Throughput>, 1>(
ingress::Plan::none(),
dope_manifold::service::bindings::failures::Root,
setup,
set,
runtime.driver(),
).expect("install EOF connector");

                            let now = runtime.driver().driver_ref().clock().now();
                            let result = Session::run_at(runtime,
                                host,
                                now.into(),
                                Duration::from_secs(2),
                                |app| {
                                    let progress = app.drive_on((Deadline::from(now), Duration::from_secs(2)),
                                        Until(|| held.hits() != 0),
                                    )
                                    ;
                                    assert!(
                                        progress.is_ok(),
                                        "hold plaintext before EOF: {progress:?}, counts {:?}",
                                        [conn.hits(), held.hits(), closed.hits()],
                                    );
                                    assert_eq!(closed.hits(), 0);
                                    app.drive_on((now.clamp_add(lifetime.get()), Duration::from_secs(2)),
                                        Until(|| closed.hits() == 1),
                                    )
                                    .expect("timeout retires held EOF");
                                },
                            );
                            assert!(result.is_ok(), "application teardown");

}
                },
                |native| native.expect("native lifecycle"),
            );

            assert_reclaimed(&reclaim);
            assert_eq!([conn.hits(), closed.hits()], [1; 2]);
            assert_eq!(input.take(), b"x");
            audit.checked((0, 0));
            assert!(
                peer.finish()
                    .expect("peer finish")
                    .expect("peer I/O")
                    .is_empty()
            );
        },
    )
    .expect("spawn EOF peer");
}
