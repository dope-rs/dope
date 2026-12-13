use dope_core::executor::session::PROPAGATE;
pub mod common;
use dope_test::turn::Reach as _;

use std::{net::Shutdown, rc::Rc, time::Duration};

use dope_core::driver::route::{KeyTag, Tag};
use dope_manifold::{
    app::env::Bundle,
    client::close,
    network::wire::{
        self, Identity, failure,
        receive::{self, mode::Disabled},
    },
    service::bindings::failures::end,
    timing::Balanced,
};
use dope_net::tcp::Tcp;
use dope_test::harness::Executor;
use dope_test::{
    harness::{observe::Trace, signals::Gate},
    reclaim::Reports,
    turn,
};
use o3::base::time::Positive;

use crate::common::{
    manifold::client::switch::terminal::{
        Peer,
        failure::{Cause, Fault},
        plain::{Event, Mode, Plaintext},
    },
    scenario::case::Connector,
};

#[test]
fn plaintext_before_failure() {
    for mode in [Mode::Ready, Mode::Yield, Mode::Blocked, Mode::Timeout] {
        let events = run::<Fault>(mode, None);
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
    }
}

fn run<W>(mode: Mode, parsed: Option<Gate>) -> Rc<Trace<Event, 10>>
where
    W: wire::Spec<OpenFailure = failure::Never> + 'static,
    W::Receive: receive::Policy<W, Credit = Disabled>,
    for<'d> W::Runtime<'d, 'd, KeyTag<0>>: Default,
    for<'d> Plaintext: end::Sink<'d, 'd, W>,
{
    let (listener, addr) = Peer::bind().expect("bind plaintext peer");
    let events = Rc::new(Trace::new());
    let conn = Gate::new();
    let closed = Gate::new();
    let mut setup = Peer::connector(addr);
    if matches!(mode, Mode::Timeout) {
        setup = setup.lifetime(Positive::from_millis::<100>());
    }
    let app = Plaintext {
        mode,
        events: events.clone(),
        conn: conn.clone(),
        parsed: parsed.clone(),
        closed: closed.clone(),
    };
    let (config, plan, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, W, Balanced>>()
        .expect("prepare plain client");
    let stream = {
        let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
        let output = Executor((), config)
            .try_run(&mut reports, |session, domains, seed| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, W, Balanced>>(
                    plan,
                    catalog,
                    app,
                    session.driver(),
                    common::route(seed),
                    domains,
                )
                .expect("native preparation");
                PROPAGATE
                    .run(session, host, Duration::from_secs(2), |case| {
                        case.reach(&conn, 1);
                        let stream = listener.accept().expect("plain peer");
                        if let Some(parsed) = &parsed {
                            stream.write_all(b"P").expect("write partial input");
                            case.reach(parsed, 1);
                            assert!(matches!(
                                &*events.values().expect("partial input events"),
                                [Event::Parse { len: 1, .. }]
                            ));
                            stream.write_all(b"HH").expect("complete input");
                            case.reach(parsed, 4);
                            stream.write_all(b"Q").expect("start three-byte input");
                            case.reach(parsed, 5);
                            stream.write_all(b"R").expect("write incomplete input");
                            stream.shutdown(Shutdown::Write).expect("input EOF");
                        } else {
                            stream
                                .write_all(b"H")
                                .expect("write head with wire failure");
                        }
                        let result = turn::TEST.try_wait(case, &closed, 1);
                        assert!(
                            result.is_ok(),
                            "{mode:?}: {result:?}; {:?}",
                            events.values().expect("terminal events")
                        );
                        stream
                    })
                    .expect("application lifecycle")
            })
            .expect("native lifecycle");
        reports.assert_empty();
        output
    };
    assert_eq!(stream.read(&mut [0]).expect("wait for close"), 0);
    events
}

#[test]
fn parse_partial_and_retry() {
    let events = run::<Identity>(Mode::Ready, Some(Gate::new()));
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
                Event::Parse { len: 1, .. },
                Event::Quarantined,
                Event::Eof(2),
                Event::Closed(close::Reason::Remote)
            ] if first == retry && *tail != first.wrapping_add(2)
        ),
        "plain parse order: {events:?}"
    );
}
