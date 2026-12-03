use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{cell::Cell, rc::Rc, time::Duration};

use dope_core::driver::{
    route::{KeyTag, Tag},
    settings::Config,
};
use dope_manifold::{app::env::Bundle, client::close, timing::Balanced};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{self, Progress as _},
    },
    reclaim::Reports,
};
use o3::depot::capacity;

use crate::common::{
    manifold::client::switch::terminal::failure::{
        Cause, Event, Failure, Fault, outgoing::Outgoing,
    },
    scenario::case::attempt::{Attempt, Mailbox},
};

#[test]
fn wire_failure_wins() {
    let listener =
        peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind wire-failure peer");
    let conn = signals::Gate::new();
    let events = Rc::new(Trace::new());
    let closed = signals::Gate::new();
    let config = Config::for_profile::<Balanced>();
    let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
    let stream = ().run(
        config,
        Mailbox::<(), ()>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let source = storage.pinned().get_ref();
            let (engine, attempt) =
                Attempt::new(listener.local_addr().expect("wire-failure peer address"))
                    .build::<KeyTag<0>, _, Bundle<Tcp, Fault, Balanced>, _>(
                        Failure {
                            events: events.clone(),
                            conn: conn.clone(),
                            recv_drained: Cell::new(false),
                            closed: closed.clone(),
                        },
                        source,
                        Fault,
                        core.driver(),
                    )
                    .expect("native preparation");
            let result = Session::run_for(core,
                engine,
                Duration::from_secs(2),
                |case| {
                    let ready = fibers::TEST.try_wait(case, &conn, 1);
                    assert!(
                        ready.is_ok(),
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
                    let ended = fibers::TEST.try_wait(case, &closed, 1);
                    assert!(
                        ended.is_ok(),
                        "close: {ended:?}; {:?}",
                        events.values().expect("terminal observations")
                    );
                    stream
                },
            );
            let _ = attempt.cancel();
            result.expect("application lifecycle")
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reports.events(), Ok([])), "{reports:?}");
    let events = events.values().expect("terminal observations");
    assert!(
        matches!(
            &*events,
            [
                Event::Connected { .. },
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
            let config = Config::for_profile::<Balanced>();
            let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
            ().run(
                config,
                Mailbox::<(), ()>::new(capacity::Count::new(1)),
                (),
                &mut reports,
                |(), storage, core| {
                    let source = storage.pinned().get_ref();
                    let (engine, attempt) = Attempt::new(peer.addr())
                        .build::<KeyTag<0>, _, Bundle<Tcp, Outgoing<LATE>, Balanced>, _>(
                            Failure {
                                events: Rc::clone(&events),
                                conn: conn.clone(),
                                recv_drained: Cell::new(true),
                                closed: closed.clone(),
                            },
                            source,
                            Outgoing::<LATE>,
                            core.driver(),
                        )
                        .expect("native preparation");
                    let result = Session::run_for(core, engine, Duration::from_secs(2), |case| {
                        fibers::TEST
                            .try_wait(case, &closed, 1)
                            .expect("drive close");
                    });
                    let _ = attempt.cancel();
                    result.expect("application lifecycle");
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(matches!(reports.events(), Ok([])), "{reports:?}");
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
