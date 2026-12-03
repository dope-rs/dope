use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{net::Shutdown, rc::Rc, time::Duration};

use dope_core::driver::route::KeyTag;
use dope_manifold::network::wire::Identity;
use dope_manifold::{app::env::Bundle, client::close, timing::Balanced};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers::Wait,
    harness::{GUARD, observe::Trace, peer, signals::Gate},
};
use o3::base::time::Positive;

use crate::common::{
    manifold::client::switch::terminal::{
        failure::{Cause, Fault},
        plaintext::{Event, Mode, Plaintext},
    },
    scenario::case::Connector,
};

#[test]
fn plaintext_precedes_failure() {
    for mode in [Mode::Ready, Mode::Yield, Mode::Blocked, Mode::Timeout] {
        let listener =
            peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind plaintext peer");
        let events = Rc::new(Trace::new());
        let conn = Gate::new();
        let closed = Gate::new();
        let connector = Connector::<1>::new(
            listener.local_addr().expect("plaintext peer address"),
            Duration::from_millis(10),
            Duration::from_millis(50),
        );
        let connector = if matches!(mode, Mode::Timeout) {
            connector.lifetime(Positive::from_millis::<100>())
        } else {
            connector
        };
        let scenario_connector = connector;
        let scenario_application = Plaintext {
            mode,
            events: events.clone(),
            conn: conn.clone(),
            parsed: None,
            closed: closed.clone(),
        };
        let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
            .prepare::<KeyTag<0>, Bundle<Tcp, Fault, Balanced>>()
            .expect("prepare terminal client");
        let stream = {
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
                    let scenario_host =
                        Connector::build::<KeyTag<0>, _, Bundle<Tcp, Fault, Balanced>>(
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
                            assert!(matches!(
                                dope_test::fibers::TEST.try_wait(case, &conn, 1),
                                Ok(Wait::Reached)
                            ));
                            let stream = listener
                                .accept_for(GUARD)
                                .expect("accept plaintext peer")
                                .expect("connected plaintext peer");
                            stream.set_nodelay(true).expect("plaintext nodelay");
                            stream
                                .read_wait(Some(GUARD))
                                .expect("plaintext read deadline");
                            stream
                                .write_wait(Some(GUARD))
                                .expect("plaintext write deadline");
                            stream
                                .write_all(b"H")
                                .expect("write head with wire failure");
                            let result = dope_test::fibers::TEST.try_wait(case, &closed, 1);
                            assert!(
                                matches!(result, Ok(Wait::Reached)),
                                "{mode:?}: {result:?}; {:?}",
                                events.values().expect("terminal events")
                            );
                            stream
                        },
                    )
                    .expect("application lifecycle")
                },
                |native| native.expect("native lifecycle"),
            );
            crate::common::manifold::client::assert_reclaimed(&reports);
            output
        };
        let events = events.values().expect("terminal events");
        let ordered = match mode {
            Mode::Ready => matches!(
                &*events,
                [
                    Event::Head(b'H'),
                    Event::Failed(Cause::Receive, None),
                    Event::Quarantined,
                    Event::Closed(close::Reason::Transport)
                ]
            ),
            Mode::Yield | Mode::Blocked => matches!(
                &*events,
                [
                    Event::Head(b'H'),
                    Event::Settled {
                        byte: b'H',
                        closing: false,
                        expired: false
                    },
                    Event::Failed(Cause::Receive, None),
                    Event::Quarantined,
                    Event::Closed(close::Reason::Transport)
                ]
            ),
            Mode::Timeout => matches!(
                &*events,
                [
                    Event::Head(b'H'),
                    Event::Failed(Cause::Receive, None),
                    Event::Quarantined,
                    Event::Settled {
                        byte: b'H',
                        closing: true,
                        expired: true
                    },
                    Event::Closed(close::Reason::Transport)
                ]
            ),
        };
        assert!(ordered, "{mode:?}: terminal order {events:?}");
        assert_eq!(stream.read(&mut [0]).expect("wait for close"), 0);
    }
}

#[test]
fn plain_parse_preserves_partial_and_retry() {
    let listener = peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind plain peer");
    let events = Rc::new(Trace::new());
    let conn = Gate::new();
    let parsed = Gate::new();
    let closed = Gate::new();
    let scenario_connector = Connector::<1>::new(
        listener.local_addr().expect("plain peer address"),
        Duration::from_millis(10),
        Duration::from_millis(50),
    );
    let scenario_application = Plaintext {
        mode: Mode::Ready,
        events: events.clone(),
        conn: conn.clone(),
        parsed: Some(parsed.clone()),
        closed: closed.clone(),
    };
    let (scenario_runtime, scenario_plan, scenario_catalog) = scenario_connector
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Balanced>>()
        .expect("prepare plain client");
    let stream = {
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
                let scenario_host =
                    Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Balanced>>(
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
                        assert!(matches!(
                            dope_test::fibers::TEST.try_wait(case, &conn, 1),
                            Ok(Wait::Reached)
                        ));
                        let stream = listener
                            .accept_for(GUARD)
                            .expect("accept plain peer")
                            .expect("connected plain peer");
                        stream.set_nodelay(true).expect("plain nodelay");
                        stream.read_wait(Some(GUARD)).expect("plain read deadline");
                        stream
                            .write_wait(Some(GUARD))
                            .expect("plain write deadline");
                        stream.write_all(b"P").expect("write partial input");
                        assert!(matches!(
                            dope_test::fibers::TEST.try_wait(case, &parsed, 1),
                            Ok(Wait::Reached)
                        ));
                        assert!(matches!(
                            &*events.values().expect("partial input events"),
                            [Event::Parse { len: 1, .. }]
                        ));
                        stream.write_all(b"HH").expect("complete input");
                        assert!(matches!(
                            dope_test::fibers::TEST.try_wait(case, &parsed, 4),
                            Ok(Wait::Reached)
                        ));
                        stream.shutdown(Shutdown::Write).expect("input EOF");
                        assert!(matches!(
                            dope_test::fibers::TEST.try_wait(case, &closed, 1),
                            Ok(Wait::Reached)
                        ));
                        stream
                    },
                )
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        crate::common::manifold::client::assert_reclaimed(&reports);
        output
    };
    let events = events.values().expect("plain parse events");
    assert!(
        matches!(
            &*events,
            [
                Event::Parse { len: 1, .. },
                Event::Parse { pointer: first, len: 2 },
                Event::Parse { pointer: retry, len: 2 },
                Event::Head(b'P'),
                Event::Parse { pointer: tail, len: 1 },
                Event::Head(b'H'),
                Event::Quarantined,
                Event::Closed(close::Reason::Remote)
            ] if first == retry && *tail != first.wrapping_add(2)
        ),
        "plain parse order: {events:?}"
    );
    assert_eq!(stream.read(&mut [0]).expect("wait for close"), 0);
}
