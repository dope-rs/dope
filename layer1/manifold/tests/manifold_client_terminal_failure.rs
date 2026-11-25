use crate::common::scenario::RuntimeCase as _;
pub mod common;

use std::{cell::Cell, rc::Rc, time::Duration};

use dope_core::driver::route::KeyTag;
use dope_manifold::{app::env::Bundle, client::close, timing::Balanced};
use dope_manifold::network::connection::pool::recv::input;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire;
use dope_manifold::network::wire::receive;
use dope_manifold::network::wire::receive::mode::Disabled;
use dope_test::{
    fibers::Wait,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{self, Progress as _},
    },
};

use crate::common::{
    manifold::client::switch::terminal::{
        Terminal,
        clean::Clean,
        failure::{Cause, Event, Failure, Fault, outgoing::Outgoing},
        reject::Reject,
    },
    scenario::case::{Connector, PendingSession, Value},
};

#[test]
fn wire_failure_wins() {
    let listener =
        peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind wire-failure peer");
    let conn = signals::Gate::new();
    let events = Rc::new(Trace::new());
    let closed = signals::Gate::new();

    let scenario_connector = Connector::<1>::new(
        listener.local_addr().expect("wire-failure peer address"),
        Duration::from_millis(10),
        Duration::from_millis(50),
    );
    let scenario_application = PendingSession::new(Failure {
        events: events.clone(),
        conn: conn.clone(),
        recv_drained: Cell::new(false),
        closed: closed.clone(),
    });
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Fault, Balanced>>()
        .expect("prepare actual client layout");

    let stream = scenario_runtime.run(
    <KeyTag<0> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, mut session| {
        let mut scenario_completion = dope_runtime::executor::session::Completion::new();
let scenario_host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Fault, Balanced>>(
    scenario_plan, scenario_catalog, scenario_application, &mut session.driver(),
).expect("native preparation");
        session.with_quiesce(
            &mut scenario_completion, scenario_host,
            std::time::Duration::from_secs(2),
            |mut case| {
        let ready = case.try_wait(&conn, 1);
        assert!(
            matches!(ready, Ok(Wait::Reached)),
            "connect: {ready:?}; {:?}",
            events.values().expect("terminal observations")
        );
        let rule = close::Directive::permanent(close::Reason::Local(
            close::LocalOrigin::ApiRequest,
        ));
        assert!(
            matches!(events.values().expect("terminal observations").first(), Some(Event::Connected {
                applied: Some(applied)
            }) if *applied == rule),
            "connection: {:?}",
            events.values().expect("terminal observations")
        );
        let stream = listener
            .accept_for(GUARD)
            .expect("accept wire-failure peer")
            .expect("connected wire-failure peer");
        stream.set_nodelay(true).expect("wire-failure nodelay");
        stream.read_wait(Some(GUARD)).expect("wire-failure read deadline");
        stream.write_wait(Some(GUARD)).expect("wire-failure write deadline");
        stream.write_all(b"X").expect("write failing wire input");
        let ended = case.try_wait(&closed, 1);
        assert!(
            matches!(ended, Ok(Wait::Reached)),
            "close: {ended:?}; {:?}",
            events.values().expect("terminal observations")
        );
        stream
    },
        ).expect("application lifecycle")

    }),
);
    let events = events.values().expect("terminal observations");
    assert!(
        matches!(
            &*events,
            [
                Event::Connected { .. },
                Event::Quarantined,
                Event::Failed(Cause::Receive, None),
                Event::Closed(close::Reason::Transport)
            ]
        ),
        "terminal sequence: {events:?}"
    );
    stream
        .read_to_end(&mut Vec::new())
        .expect("wait for failed connection close");
}

#[test]
fn close_error_once() {
    outgoing::<false>();
}

#[test]
fn completion_error_once() {
    outgoing::<true>();
}

fn outgoing<const LATE: bool>() {
    peer::TcpScript::with(
        |stream| {
            let mut output = Vec::new();
            stream.read_to_end(&mut output).map(|_| output)
        },
        |peer| {
            let conn = signals::Gate::new();
            let closed = signals::Gate::new();
            let events = Rc::new(Trace::new());
            let scenario_connector = Connector::<1>::new(
                peer.addr(),
                Duration::from_millis(10),
                Duration::from_millis(50),
            );
            let scenario_application = PendingSession::new(Failure {
                events: Rc::clone(&events),
                conn: conn.clone(),
                recv_drained: Cell::new(true),
                closed: closed.clone(),
            });
            let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
                .prepare::<KeyTag<0>, Bundle<Tcp, Outgoing<LATE>, Balanced>>()
                .expect("prepare outgoing failure client");
            scenario_runtime.run(
                <KeyTag<0> as dope_core::driver::route::Tag>::ROUTE,
                dope_test::scope::Run::new(|_, mut session| {
                    let mut scenario_completion =
                        dope_runtime::executor::session::Completion::new();
                    let scenario_host =
                        Connector::build::<KeyTag<0>, _, Bundle<Tcp, Outgoing<LATE>, Balanced>>(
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
                                    case.try_wait(&closed, 1).expect("drive close"),
                                    Wait::Reached
                                );
                            },
                        )
                        .expect("application lifecycle")
                }),
            );
            let events = events.values().expect("terminal observations");
            let expected = if LATE {
                Cause::Completion
            } else {
                Cause::Close
            };
            assert!(
                matches!(
                    &*events,
                    [
                        Event::Connected { .. },
                        Event::Quarantined,
                        Event::Failed(cause, None),
                        Event::Closed(close::Reason::Transport),
                    ] if *cause == expected
                ),
                "terminal sequence: {events:?}"
            );
            assert_eq!([conn.hits(), closed.hits()], [1; 2]);
            let expected: &[u8] = if LATE { b"!" } else { b"" };
            assert_eq!(
                peer.finish().expect("peer finish").expect("peer I/O"),
                expected
            );
        },
    )
    .expect("spawn outgoing failure peer");
}

#[test]
fn protocol_closes() {
    run::<wire::Identity>();
}

#[test]
fn app_failure_wins() {
    run::<Clean>();
}

fn run<W>()
where
    W: input::Execution,
    W::Receive: receive::Policy<W, Credit = Disabled>,
    W: 'static,
    for<'d> <W as wire::Spec>::Runtime<'d, 'd, KeyTag<0>>: Default,
    for<'test, 'd> Value<&'test Terminal<Reject>>:
        dope_manifold::client::session::Target<'d, KeyTag<0>, 1>
        + dope_manifold::client::session::Connected<'d, KeyTag<0>>
        + dope_manifold::client::session::Exhausted<'d, KeyTag<0>>
        + dope_manifold::client::session::Failed<'d, KeyTag<0>>
        + dope_manifold::client::session::policy::Compatible<'d, 'd, W, KeyTag<0>>,
    for<'test, 'd> <Value<&'test Terminal<Reject>> as dope_manifold::client::session::Session<'d, KeyTag<0>>>::Codec:
        dope_manifold::client::session::codec::Codec<
            Staging = dope_manifold::client::session::codec::staging::Buffered,
        >,
    for<'test, 'w, 'd> dope_manifold::app::Host<
        dope_manifold::network::client::Pool<
            'w, 'd, KeyTag<0>, 1, Value<&'test Terminal<Reject>>,
            dope_manifold::service::sync::Preserve,
            std::net::SocketAddr, Bundle<Tcp, W, Balanced>, 1,
        >,
    >: dope_runtime::executor::raw::App<'d>,
{
    peer::TcpScript::with(
        |stream| {
            stream.write_all(b"X")?;
            stream.read_to_end(&mut Vec::new())
        },
        |peer| {
            let terminal = Terminal::new(Reject);
            let commit = terminal.commit.handle();
            let settled = terminal.settled.handle();
            let closed = terminal.closed.handle();
            let audit = &terminal.audit;

            let scenario_connector = Connector::<1>::new(
                peer.addr(),
                Duration::from_millis(10),
                Duration::from_millis(50),
            );
            let scenario_application = Value::new(&terminal);
            let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
                .prepare::<KeyTag<0>, Bundle<Tcp, W, Balanced>>()
                .expect("prepare actual client layout");

            scenario_runtime.run(
                <KeyTag<0> as dope_core::driver::route::Tag>::ROUTE,
                dope_test::scope::Run::new(|_, mut session| {
                    let mut scenario_completion =
                        dope_runtime::executor::session::Completion::new();
                    let scenario_host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, W, Balanced>>(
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
                                for gate in [&commit, &settled, &closed] {
                                    let waited = case.try_wait(gate, 1);
                                    audit.checked((0, 0));
                                    assert!(
                                        matches!(waited, Ok(Wait::Reached)),
                                        "progress: {waited:?}"
                                    );
                                }
                            },
                        )
                        .expect("application lifecycle")
                }),
            );

            audit.checked((0, 0));
            assert_eq!([commit.hits(), settled.hits(), closed.hits()], [1; 3]);
            assert_eq!(terminal.phase.get(), 3);
            assert!(matches!(peer.finish(), Ok(Ok(_))), "finish protocol peer");
        },
    )
    .expect("spawn protocol peer");
}
