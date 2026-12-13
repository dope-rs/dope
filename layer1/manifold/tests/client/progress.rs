use dope_core::executor::root::Runner as _;
use dope_core::{driver::schedule::clock::Deadline, executor::session::PROPAGATE};
use dope_test::turn::Reach as _;

use std::{cell::Cell, mem, net, rc::Rc, time::Duration};

use dope_core::{
    driver::{
        result::SubmitError,
        route::{Id, KeyTag, lease},
        schedule,
    },
    io::socket::option,
};
use dope_manifold::client::conn::open;
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::{app::env::Bundle, timing::Throughput};
use dope_net::tcp::{StreamConfig, Tcp};
use dope_test::harness::Executor;
use dope_test::{
    harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
    turn,
};
use o3::depot::arena::slab::Vacancy;

use crate::common::{
    manifold::client::{
        Case, Report,
        kind::{
            Yielding,
            redial::{BACKOFF, Mode, Redial},
        },
    },
    scenario::case::Connector,
};

#[test]
fn retained_input_progress() {
    use crate::common::manifold::client::switch::terminal::plain::{Burst, Event, Plaintext};

    let peer = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peer");
    let retry = Duration::from_secs(1);
    let setup = Connector::<1>::new(peer.local_addr().expect("peer address"), retry, retry);
    let (config, plan, catalog) = setup
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("client resources");
    let conn = Gate::new();
    let events = Rc::new(Trace::new());
    let burst = Burst {
        body: *b"x",
        ..Burst::default()
    };
    let client = Plaintext {
        mode: &burst,
        conn: conn.clone(),
        events: events.clone(),
        parsed: None,
        closed: Gate::new(),
    };
    let mut reports = Reports::new(config, [Id::fixed::<0>()]);
    let stream = Executor((), config)
        .try_run(&mut reports, |core, domains, seed| {
            let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
                plan,
                catalog,
                client,
                core.driver(),
                crate::common::route(seed),
                domains,
            )
            .expect("native preparation");
            PROPAGATE
                .run(core, host, Duration::from_secs(2), |app| {
                    app.reach(&conn, 1);
                    let stream = peer.accept_in(Some(GUARD)).expect("connected peer");
                    stream.write_all(b"x").expect("retained input");
                    app.reach(&burst.resumed.handle(), 1);
                    app.reach(&burst.drained.handle(), 1);
                    stream
                })
                .expect("application lifecycle")
        })
        .expect("native lifecycle");
    reports.assert_empty();
    let events = events.values().expect("events");
    assert!(
        matches!(&*events, [Event::Head(b'x'), Event::Settled { byte: b'x', closing: false, .. }, rest @ ..]
        if rest.iter().all(|event| matches!(event, Event::Quarantined | Event::Closed(_)))),
        "{events:?}"
    );
    assert_ne!(
        burst.at_resume.get(),
        0,
        "input resumes before the producer is exhausted"
    );
    assert_eq!(burst.left.get(), 0);
    stream.read_wait(Some(GUARD)).expect("peer read deadline");
    let sent = peer::Peer::try_read_all(&stream).expect("request drain");
    assert_eq!(sent, [b'x'; 3 * schedule::LIMIT]);
}

#[test]
fn exhaustion_keeps_timeout() {
    use std::time::Instant;

    use dope_core::{driver::route::table::conn::Capacity, io::socket};
    use dope_manifold::{
        client::{
            attempt::StreamTarget,
            conn::engine,
            session::{codec::staging, ingress},
            side,
        },
        network::client::topology::plan,
        service::bindings::failures,
    };
    use o3::{base::time::Positive, depot::capacity};

    use crate::common::{
        contract::codec,
        manifold::{
            client::{
                connect::open::{First, Opening},
                probe::Probe,
            },
            root::Until,
        },
        scenario::{Runtime, case::attempt::Mailbox},
    };

    let server = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let layout = plan::Layout::<KeyTag<0>, { schedule::LIMIT + 1 }>::new(schedule::LIMIT + 1)
        .expect("client layout");
    let runtime = Runtime::try_for_plan::<Throughput, _>(&layout).expect("client resources");
    let audit = Rc::new(Report::default());
    let live = LocalGate::new();
    let expired = Gate::new();
    let redial = Cell::new(None);

    Executor::stored(
        runtime.config(),
        Mailbox::<()>::new(capacity::Count::new((schedule::LIMIT + 1) as u32)),
        [Id::fixed::<0>()],
        |storage, core, domains, seed| {
            let (origin, leaf) = crate::common::route(seed).split();
            let (claim, stage) = lease::Claim::<KeyTag<0>>::new(leaf);
            let source = storage.pinned().get_ref();
            let target = || StreamTarget::new(&addr, Default::default());
            let primary = source
                .try_reserve()
                .expect("primary attempt")
                .start(0, target(), None);
            let hot = Cell::new(None);
            let ready = Cell::new(None);
            let running = Cell::new(true);
            let refills = Cell::new(0);
            let refill = || {
                drop(hot.take());
                if running.get() {
                    refills.set(refills.get() + 1);
                    hot.set(Some(source.try_reserve().expect("recycled attempt").start(
                        0,
                        target(),
                        None,
                    )));
                }
            };
            let app = audit.case(Probe {
                timeout: Some(Positive::from_millis::<20>()),
                peer: |peer: socket::View<'_>, target| {
                    assert_eq!(peer.into_std().expect("TCP peer"), addr);
                    ready.set(Some(target));
                },
                gate: live.handle(),
                start: Instant::now(),
                redial: &redial,
                rejected: &refill,
                expired: Some(&expired),
            });
            let ingress = staging::Storage::try_new::<KeyTag<0>, _, _, _>(
                &codec::Pending,
                ingress::Plan::none(),
                Capacity::fixed::<{ schedule::LIMIT + 1 }>(),
                origin,
                stage,
                domains,
            )
            .expect("client session");
            {
                let engine = engine::Machine::<
                    engine::Bundle<_, _, _, Bundle<Tcp, First, Throughput>>,
                >::prepare(
                    Local::new(Opening(true)),
                    (ingress, failures::Root, app),
                    source,
                    side::Disabled,
                    (
                        side::Capacities::standard(Capacity::fixed::<{ schedule::LIMIT + 1 }>()),
                        Default::default(),
                        None,
                    ),
                    claim,
                    core.driver(),
                )
                .expect("connector installation");
                let now = core.driver().driver_ref().clock().now();
                PROPAGATE
                    .run(core, engine, (now.into(), Duration::from_secs(2)), |app| {
                        app.run_turns(
                            (Deadline::from(now), Duration::from_secs(1)),
                            Until(|| live.handle().hits() == 1),
                        )
                        .expect("primary connected");
                        refill();
                        ready.get().expect("connection wake").wake();
                        let result = app.run_turns(
                            (
                                now.clamp_add(Duration::from_millis(20)),
                                Duration::from_millis(150),
                            ),
                            Until(|| {
                                if expired.hits() != 1 {
                                    return false;
                                }
                                running.set(false);
                                drop(hot.take());
                                true
                            }),
                        );
                        running.set(false);
                        drop(hot.take());
                        assert!(refills.get() >= schedule::LIMIT);
                        assert_eq!(
                            expired.hits(),
                            1,
                            "zero-budget activations preserve the pending liveness phase"
                        );
                        assert!(result.is_ok(), "inbound timeout progresses");
                    })
                    .expect("application teardown");
            }
            let _ = primary.cancel();
        },
    );
    audit.assert_idle();
    assert_eof(&server);
}

fn assert_eof(server: &peer::TcpAcceptor<'_>) {
    let stream = server.accept_in(Some(GUARD)).expect("accept held peer");
    stream.read_wait(Some(GUARD)).expect("peer read deadline");
    assert_eq!(stream.read(&mut [0]).expect("close held connection"), 0);
}

#[test]
fn close_controls_redial() {
    redial::<1>(Mode::Reconnect);
    redial::<1>(Mode::Permanent);
    for cause in [
        open::Exhaustion::Submission(SubmitError::from(Vacancy::NoIdentity)),
        open::Exhaustion::Identity,
    ] {
        redial::<2>(Mode::Exhausted(cause));
    }
}

fn redial<const N: usize>(kind: Mode) {
    let listener = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
    let addr = listener.local_addr().expect("listener address");
    let mut held = [None, None];
    let gates = <[LocalGate; 5]>::default();
    let [conn, begun, steps, closed, notice] = gates.each_ref().map(LocalGate::handle);
    let events = Trace::<(open::Exhaustion, u32, u32), 2>::new();
    let audit = Rc::new(Report::default());
    let handler = Case {
        state: Redial {
            kind,
            conn,
            begun,
            steps,
            closed,
            pending: Cell::new(false),
        },
        audit: Rc::clone(&audit),
        exhaustion: (notice, &events),
    };
    let (config, layout, catalog) = Connector::<N>::new(addr, BACKOFF, BACKOFF)
        .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("client layout");
    let expected = if matches!(kind, Mode::Permanent) {
        1
    } else {
        2
    };
    let pause = BACKOFF.saturating_mul(4);
    Executor::audit(config, [Id::fixed::<0>()], |session, domains, seed| {
        let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
            layout,
            catalog,
            handler,
            session.driver(),
            crate::common::route(seed),
            domains,
        )
        .expect("native preparation");
        PROPAGATE
            .run(session, host, Duration::from_secs(2), |case| {
                for (index, slot) in held.iter_mut().take(expected).enumerate() {
                    case.reach(&conn, index as u32 + 1);
                    *slot = Some(listener.accept_in(Some(GUARD)).expect("connected peer"));
                    if index + 1 == N {
                        case.reach(&closed, 1);
                    }
                }
                if !matches!(kind, Mode::Reconnect) {
                    turn::TEST.try_pause(case, pause).expect("hold peers");
                }
                if matches!(kind, Mode::Exhausted(_)) {
                    assert_eq!((conn.hits(), closed.hits(), notice.hits()), (2, 1, 0));
                    drop(mem::take(&mut held));
                    case.reach(&notice, 1);
                    turn::TEST
                        .try_pause(case, pause)
                        .expect("observe terminal admission");
                }
            })
            .expect("application lifecycle")
    });
    assert!(listener.try_accept().expect("accept check").is_none());
    audit.assert_idle();
    assert_eq!([conn.hits(), closed.hits()], [expected as u32; 2]);
    if let Mode::Exhausted(cause) = kind {
        assert_eq!(notice.hits(), 1);
        assert_eq!(
            &*events.values().expect("exhaustion observation"),
            &[(cause, 2, 2)]
        );
    } else {
        assert_eq!(notice.hits(), 0);
        assert_eq!(held.iter().flatten().count(), expected);
        assert_eq!(steps.hits(), begun.hits() + 1);
        if matches!(kind, Mode::Permanent) {
            assert_eq!((begun.hits(), steps.hits()), (1, 2));
        }
    }
}

#[test]
fn quiesce_before_retire() {
    use dope_core::driver::{route::table::conn::Capacity, settings};
    use dope_manifold::client::attempt::StreamTarget;
    use dope_net::Transport as _;
    use o3::depot::capacity;

    use crate::common::scenario::case::attempt::{self, Mailbox};

    let server = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let conn = Gate::new();
    let quiesced = Gate::new();
    let retired = Gate::new();
    let checks = Rc::new(Cell::new(0));
    let audit = Rc::new(Report::default());
    let config = settings::Config::for_profile::<Throughput>();
    Executor::stored(
        config,
        Mailbox::<()>::new(capacity::Count::new(1)),
        [Id::fixed::<0>()],
        |storage, core, _: &mut (), seed| {
            let source = storage.pinned().get_ref();
            let target = StreamTarget::new(
                &addr,
                Tcp::options(StreamConfig {
                    no_delay: Some(option::Switch::On),
                    ..Default::default()
                }),
            );
            let attempt = source
                .try_reserve()
                .expect("attempt slot")
                .start(0, target, None);
            let app = audit.case(Yielding {
                conn: conn.clone(),
                quiesced: quiesced.clone(),
                retired: retired.clone(),
                pending: Cell::new(false),
                checks: Rc::clone(&checks),
            });
            let engine = attempt::prepare(
                source,
                app,
                Capacity::fixed::<1>(),
                core.driver(),
                crate::common::route(seed),
            )
            .expect("connector installation");
            let output = PROPAGATE.run(core, engine, Duration::from_secs(2), |app| {
                app.reach(&conn, 1);
                app.reach(&quiesced, 1);
                app.reach(&retired, 1);
            });
            let held = !source.has_room();
            let _ = attempt.cancel();
            assert!(held, "terminal attempt lease");
            output.expect("application lifecycle");
        },
    );
    audit.assert_idle();
    assert_eq!((conn.hits(), quiesced.hits(), retired.hits()), (1, 1, 1));
    assert_eq!(checks.get(), 2);
    assert_eof(&server);
}
