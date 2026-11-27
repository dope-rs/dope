use crate::common::scenario::RuntimeCase as _;
pub mod common;

use crate::common::manifold::client::assert_reclaimed;

use std::{
    cell::Cell,
    net::{Ipv4Addr, Shutdown},
    rc::Rc,
    time::Duration,
};

use dope_core::driver::{
    route::{Id, KeyTag},
};
use dope_manifold::{
    app::{Host, env::Bundle, receive},
    client::{
        close::Reason,
        session::{
            self,
            codec::Codec,
            ingress,
        },
    },
    network::client::topology::plan,
    service::{Endpoint, Revision, Snapshot, health, sync},
    timing::{Balanced, Throughput},
};
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::{Identity, domain};
use dope_runtime::executor::session::Completion;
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
    manifold::client::{
        Configure as _,
        finish::{
            close::{
                observe::{Events, Session},
                run::{Exhausted, Run},
            },
            half::{AFTER_EOF, Action, Half, Progress, RESPONSE},
        },
        switch::terminal::clean::Clean,
    },
    manifold::root::Until,
    scenario::{
        Runtime,
        case::{Connector, PendingSession, Value},
    },
};

#[test]
fn parser_error_redials() {
    run(Run {
        codec: codec::Outbound,
        error: Some(errors::Inbound),
        reason: Reason::Protocol,
    });
}

#[test]
fn capacity_is_typed() {
    run(Run {
        codec: Exhausted,
        error: None::<std::convert::Infallible>,
        reason: Reason::Ingress(receive::Failure::ParseCapacity),
    });
}

fn run<C: Codec, E: PartialEq>(case: Run<C, E>)
where
    for<'d> Value<Session<'d, C, E>>: session::Parser<'d>,
{
    let mut finish = Completion::new();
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

    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut runtime| {
            let target = Session::<C, E>::new(case.codec);
            let events = target.events.clone();
            let errors = target.errors.clone();
            let audit = target.audit.clone();
            let gate = target.gate.clone();
            let backoff =
                dope_runtime::random::HashState::new(&runtime.driver(), health::Domain::DEFAULT);
            let setup = session::Setup::new(Value::new(target), ingress::Plan::none());
            let set = Snapshot::from_one(Revision::new(1), Endpoint::new(addr, addr));
            {
                let host = plan
                    .bind(domain::Local::new(Identity), backoff)
                    .prepare::<_, _, sync::Preserve, _, Bundle<Tcp, Identity, Balanced>, 16>(
                        setup,
                        set,
                        &mut runtime.driver(),
                    )
                    .expect("create connector");

                let result = runtime.with_quiesce(
                    &mut finish,
                    Host::new(host),
                    Duration::from_secs(2),
                    |mut app| {
                        assert_eq!(
                            fibers::TEST.try_wait(&mut app, &gate, 1).expect("connect"),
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
                            fibers::TEST
                                .try_wait(&mut app, &gate, 2)
                                .expect("driver wait"),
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
                    },
                );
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
        }),
        |event| reclaim1.push(event),
        crate::common::scenario::case::checked,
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
                let scenario_application = PendingSession::new(Half {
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
                });
                let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
                    .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
                    .expect("prepare actual client layout");

                scenario_runtime.run(
                    <KeyTag<0> as dope_core::driver::route::Tag>::ROUTE,
                    dope_test::scope::Run::new(|_, mut session| {
                        let mut scenario_completion =
                            dope_runtime::executor::session::Completion::new();
                        let scenario_host =
                            Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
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
                                        case.try_wait(&conn, 1).expect("progress wait"),
                                        fibers::Wait::Reached
                                    );
                                    assert_eq!(
                                        case.try_wait(&parked, 2).expect("progress wait"),
                                        fibers::Wait::Reached
                                    );
                                    assert_eq!(closed.hits(), 0);
                                    release.hit();
                                    assert_eq!(
                                        case.try_wait(&closed, 1).expect("progress wait"),
                                        fibers::Wait::Reached
                                    );
                                },
                            )
                            .expect("application lifecycle")
                    }),
                );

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
    let mut finish = Completion::new();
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

            dope_test::scope::Driver::new(config).run(
    (),
dope_test::scope::Run::new(|_, mut runtime| {
                    let setup = session::Setup::new(
                        PendingSession::new(Half {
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
                        }),
                        ingress::Plan::none(),
                    );
                    let backoff = dope_runtime::random::HashState::new(&runtime.driver(), health::Domain::DEFAULT);
                    let set = Snapshot::from_one(Revision::new(1), Endpoint::new(address, address));
                    {
let host = plan.bind(domain::Local::new(Clean::<true>), backoff).prepare::<_, _, sync::Preserve, _, Bundle<Tcp, Clean<true>, Throughput>, 1>(
setup,
set,
&mut runtime.driver(),
).expect("install EOF connector");

                            let now = runtime.driver().driver_ref().clock().now();
                            let result = runtime.with_at_for(
                                &mut finish,
                                Host::new(host),
                                now.into(),
                                Duration::from_secs(2),
                                |mut app| {
                                    let progress = app.drive_for(
                                        now.into(),
                                        Duration::from_secs(2),
                                        Until(|| held.hits() == 1),
                                    )
                                    .map(|fixed| fixed.into_output());
                                    assert!(
                                        progress.is_ok(),
                                        "hold plaintext before EOF: {progress:?}, counts {:?}",
                                        [conn.hits(), held.hits(), closed.hits()],
                                    );
                                    assert_eq!(closed.hits(), 0);
                                    app.drive_for(
                                        now.clamp_add(lifetime.get()),
                                        Duration::from_secs(2),
                                        Until(|| closed.hits() == 1),
                                    )
                                    .expect("timeout retires held EOF")
                                    .into_output();
                                },
                            );
                            assert!(result.is_ok(), "application teardown");

}
                }),
                |event| reclaim.push(event),
    crate::common::scenario::case::checked,
);

            assert_reclaimed(&reclaim);
            assert_eq!([conn.hits(), held.hits(), closed.hits()], [1; 3]);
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
