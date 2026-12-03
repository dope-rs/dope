use dope_core::{
    driver::schedule::clock::Deadline,
    executor::{Build as _, session::Session},
};
pub mod common;

use std::{cell::Cell, net, rc::Rc, time::Duration};

use dope_core::{
    driver::{
        result::SubmitError,
        route::{self, Id, KeyTag},
        schedule,
    },
    io::socket::option,
};
use dope_manifold::client::open;
use dope_manifold::network::wire::Identity;
use dope_manifold::network::wire::domain::Local;
use dope_manifold::{app::env::Bundle, timing::Throughput};
use dope_net::tcp::{StreamConfig, Tcp};
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer::{self, TcpScript},
        signals::{Gate, LocalGate, Progress as _},
    },
    reclaim::Reports,
};
use o3::depot::arena::slab::Vacancy;

use crate::common::{
    manifold::client::{
        Report,
        kind::{
            Yielding,
            redial::{BACKOFF, Mode, Redial},
        },
    },
    scenario::case::Connector,
};

#[test]
fn retained_input_progress() {
    use dope_core::driver::settings::claim::Needs;
    use dope_manifold::{
        client::session::ingress,
        network::client::topology::plan,
        service::{self, bindings::failures, health, sync},
    };
    use dope_runtime::random;

    use crate::common::manifold::client::kind::Traffic;

    TcpScript::with(
        |stream| {
            stream.write_all(b"x").expect("retained input");
            let mut requests = Vec::new();
            stream.read_to_end(&mut requests).expect("request drain");
            assert_eq!(requests, vec![b'x'; 3 * schedule::LIMIT]);
        },
        |server| {
            let left = Rc::new(Cell::new(0));
            let resume = Rc::new(Cell::new(0));
            let resumed = Gate::new();
            let drained = Gate::new();
            let errors = Rc::new(Trace::new());
            let spec = plan::Spec::new(Duration::from_secs(1), Duration::from_secs(1))
                .expect("client retry policy");
            let plan = plan::Plan::<KeyTag<0>, 1>::new(1, spec).expect("client layout");
            let config = Needs::from_tree(&plan)
                .expect("client layout")
                .resolve::<Throughput>()
                .expect("client resources");
            let catalog = service::Snapshot::from_one(
                service::Revision::new(1),
                service::Endpoint::new(server.addr(), server.addr()),
            );
            let body = [b'x'];
            let app = Traffic {
                body: &body,
                left: left.clone(),
                at_resume: resume.clone(),
                resumed: resumed.clone(),
                drained: drained.clone(),
                errors: errors.clone(),
            };
            let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
            ().run(
                config,
                (),
                (),
                &mut reports,
                |(), _, core| {
                    let hash = random::HashState::new(
                        core.driver(),
                        health::Domain::for_id(<KeyTag<0> as route::App>::ID.raw()),
                    );
                    let engine = plan
                    .bind(Identity, hash)
                    .prepare::<_, _, _, sync::Preserve, _, Bundle<Tcp, Identity, Throughput>, 1>(
                        ingress::Plan::none(),
                        failures::Root,
                        app,
                        catalog,
                        core.driver(),
                    )
                    .expect("native preparation");
                    Session::run_for(core, engine, Duration::from_secs(2), |app| {
                        fibers::TEST
                            .try_wait(app, &resumed, 1)
                            .expect("input resume");
                        fibers::TEST
                            .try_wait(app, &drained, (3 * schedule::LIMIT) as u32)
                            .expect("remaining requests");
                    })
                    .expect("application lifecycle");
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(matches!(reports.events(), Ok([])), "{reports:?}");
            assert!(errors.values().expect("errors").is_empty());
            assert!(
                resume.get() != 0,
                "input resumes before the producer is exhausted"
            );
            assert_eq!(left.get(), 0);
            server.finish().expect("peer retirement");
        },
    )
    .expect("native peer");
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
    let mut reports = Reports::<_>::new(runtime.config(), [Id::fixed::<0>()]);
    let audit = Rc::new(Report::default());
    let live = LocalGate::new();
    let expired = Gate::new();
    let redial = Cell::new(None);

    ().run(
        runtime.config(),
        Mailbox::<()>::new(capacity::Count::new((schedule::LIMIT + 1) as u32)),
        (),
        &mut reports,
        |(), storage, core| {
            let source = storage.pinned().get_ref();
            let target = || StreamTarget::new(&addr, Default::default());
            let primary = source
                .try_reserve()
                .expect("primary attempt")
                .start(0, target());
            let hot = Cell::new(None);
            let ready = Cell::new(None);
            let running = Cell::new(true);
            let refills = Cell::new(0);
            let refill = || {
                drop(hot.take());
                if running.get() {
                    refills.set(refills.get() + 1);
                    hot.set(Some(
                        source
                            .try_reserve()
                            .expect("recycled attempt")
                            .start(0, target()),
                    ));
                }
            };
            let app = Probe {
                audit: audit.clone(),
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
            };
            let ingress = staging::Storage::try_new(
                &codec::Pending,
                ingress::Plan::none(),
                Capacity::fixed::<{ schedule::LIMIT + 1 }>(),
                core.driver(),
            )
            .expect("client session");
            {
                let engine =
                    engine::Machine::<_, _, _, Bundle<Tcp, First, Throughput>, _, _>::prepare(
                        Local::new(Opening(true)),
                        ingress,
                        failures::Root,
                        app,
                        source,
                        side::Disabled,
                        side::Capacities::standard(Capacity::fixed::<{ schedule::LIMIT + 1 }>()),
                        Default::default(),
                        None,
                        core.driver(),
                    )
                    .expect("connector installation");
                let now = core.driver().driver_ref().clock().now();
                Session::run_at(core, engine, now.into(), Duration::from_secs(2), |app| {
                    app.drive_on(
                        (Deadline::from(now), Duration::from_secs(1)),
                        Until(|| live.handle().hits() == 1),
                    )
                    .expect("primary connected");
                    refill();
                    let _ = ready.get().expect("connection wake").wake();
                    let result = app.drive_on(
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
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reports.events(), Ok(events) if events.is_empty()));
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    let stream = server
        .accept_for(GUARD)
        .expect("accept held peer")
        .expect("connected peer");
    stream.read_wait(Some(GUARD)).expect("peer read deadline");
    assert_eq!(stream.read(&mut [0]).expect("close held connection"), 0);
}

#[test]
fn exhaustion_waits() {
    for cause in [
        open::Exhaustion::Submission(SubmitError::from(Vacancy::IdentityExhausted)),
        open::Exhaustion::Identity,
    ] {
        let listener =
            peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
        let addr = listener.local_addr().expect("listener address");
        let conn_g = LocalGate::new();
        let conn = conn_g.handle();
        let begin_g = LocalGate::new();
        let step_g = LocalGate::new();
        let close_g = LocalGate::new();
        let closed = close_g.handle();
        let notice_g = LocalGate::new();
        let notice = notice_g.handle();
        let events = Trace::<(open::Exhaustion, u32, u32), 2>::new();
        let audit = Rc::new(Report::default());
        let setup = Connector::<2>::new(addr, BACKOFF, BACKOFF);
        let handler = Redial {
            audit: Rc::clone(&audit),
            kind: Mode::Exhausted(cause),
            conn,
            begun: begin_g.handle(),
            steps: step_g.handle(),
            closed,
            exhausted: Some((notice, &events)),
            pending: Cell::new(false),
        };
        let (config, layout, catalog) = setup
            .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("prepare two live connections");
        let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
                    layout,
                    catalog,
                    handler,
                    session.driver(),
                )
                .expect("native preparation");
                Session::run_for(session, host, Duration::from_secs(2), |case| {
                    let mut held = [const { None }; 2];
                    for (index, slot) in held.iter_mut().enumerate() {
                        fibers::TEST
                            .try_wait(case, &conn, index as u32 + 1)
                            .expect("progress");
                        *slot = Some(
                            listener
                                .accept_for(GUARD)
                                .expect("accept")
                                .expect("connected peer"),
                        );
                    }
                    fibers::TEST.try_wait(case, &closed, 1).expect("progress");
                    fibers::TEST
                        .try_pause(case, BACKOFF.saturating_mul(4))
                        .expect("retain the healthy connection");
                    assert_eq!((conn.hits(), closed.hits(), notice.hits()), (2, 1, 0));

                    drop(held);
                    fibers::TEST.try_wait(case, &notice, 1).expect("progress");
                    fibers::TEST
                        .try_pause(case, BACKOFF.saturating_mul(4))
                        .expect("observe terminal admission");
                })
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok([])), "{reports:?}");
        assert!(matches!(audit.faults.values().as_deref(), Ok([])));
        assert_eq!((conn.hits(), closed.hits(), notice.hits()), (2, 2, 1));
        assert_eq!(
            &*events.values().expect("exhaustion observation"),
            &[(cause, 2, 2)]
        );
        assert!(listener.try_accept().expect("accept check").is_none());
    }
}

#[test]
fn close_controls_redial() {
    for kind in [Mode::Reconnect, Mode::Permanent] {
        let listener =
            peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("listener");
        let addr = listener.local_addr().expect("listener address");
        let mut held = [const { None }; 2];
        let conn_g = LocalGate::new();
        let conn = conn_g.handle();
        let begin_g = LocalGate::new();
        let begun = begin_g.handle();
        let step_g = LocalGate::new();
        let steps = step_g.handle();
        let close_g = LocalGate::new();
        let closed = close_g.handle();
        let audit = Rc::new(Report::default());

        let setup = Connector::<1>::new(addr, BACKOFF, BACKOFF);
        let handler = Redial {
            audit: Rc::clone(&audit),

            kind,
            conn,
            begun,
            steps,
            closed,
            exhausted: None,
            pending: Cell::new(false),
        };
        let (config, layout, catalog) = setup
            .prepare::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("prepare actual client layout");

        let mut reports = Reports::new(config, [<KeyTag<0> as route::Tag>::ROUTE]);
        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let host = Connector::build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>>(
                    layout,
                    catalog,
                    handler,
                    session.driver(),
                )
                .expect("native preparation");
                Session::run_for(session, host, Duration::from_secs(2), |case| {
                    fibers::TEST.try_wait(case, &conn, 1).expect("progress");
                    held[0] = Some(
                        listener
                            .accept_for(GUARD)
                            .expect("accept")
                            .expect("connected peer"),
                    );
                    fibers::TEST.try_wait(case, &closed, 1).expect("progress");
                    if matches!(kind, Mode::Reconnect) {
                        fibers::TEST.try_wait(case, &conn, 2).expect("progress");
                        held[1] = Some(
                            listener
                                .accept_for(GUARD)
                                .expect("accept")
                                .expect("connected peer"),
                        );
                    } else {
                        fibers::TEST
                            .try_pause(case, BACKOFF.saturating_mul(4))
                            .expect("runtime pause");
                    }
                })
                .expect("application lifecycle")
            },
            |native| native.expect("native lifecycle"),
        );
        assert!(matches!(reports.events(), Ok([])), "{reports:?}");

        let expected = usize::from(matches!(kind, Mode::Reconnect)) + 1;
        let accepts = held.iter().flatten().count();
        assert!(listener.try_accept().expect("accept check").is_none());
        assert!(matches!(audit.values(),
            Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
        ));
        assert_eq!(conn.hits(), expected as u32);
        assert_eq!(steps.hits(), begun.hits() + 1);
        assert_eq!(closed.hits(), expected as u32);
        assert_eq!(accepts, expected);
        if matches!(kind, Mode::Permanent) {
            assert_eq!((begun.hits(), steps.hits()), (1, 2));
        }
        drop(held);
    }
}

#[test]
fn quiesce_before_retire() {
    use dope_core::driver::{route::table::conn::Capacity, settings};
    use dope_manifold::{
        client::{attempt, conn::engine, side},
        service::bindings::failures,
    };
    use dope_net::Transport as _;
    use o3::depot::capacity;

    use crate::common::scenario::case::attempt::Mailbox;

    let server = peer::TcpAcceptor::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("bind peer");
    let addr = server.local_addr().expect("peer address");
    let conn = Gate::new();
    let quiesced = Gate::new();
    let retired = Gate::new();
    let checks = Rc::new(Cell::new(0));
    let audit = Rc::new(Report::default());
    let config = settings::Config::for_profile::<Throughput>();
    let mut reports = Reports::new(config, [Id::fixed::<0>()]);
    ().run(
        config,
        Mailbox::<()>::new(capacity::Count::new(1)),
        (),
        &mut reports,
        |(), storage, core| {
            let source = storage.pinned().get_ref();
            let target = attempt::StreamTarget::new(
                &addr,
                Tcp::options(StreamConfig {
                    no_delay: Some(option::Switch::On),
                    ..Default::default()
                }),
            );
            let attempt = source.try_reserve().expect("attempt slot").start(0, target);
            let app = Yielding {
                audit: Rc::clone(&audit),
                conn: conn.clone(),
                quiesced: quiesced.clone(),
                retired: retired.clone(),
                pending: Cell::new(false),
                checks: Rc::clone(&checks),
            };
            let engine =
                engine::Machine::<_, _, _, Bundle<Tcp, Identity, Throughput>, _, _>::prepare(
                    Identity,
                    (),
                    failures::Root,
                    app,
                    source,
                    side::Disabled,
                    side::Capacities::standard(Capacity::fixed::<1>()),
                    Default::default(),
                    None,
                    core.driver(),
                )
                .expect("connector installation");
            let output = Session::run_for(core, engine, Duration::from_secs(2), |app| {
                fibers::TEST.try_wait(app, &conn, 1).expect("progress");
                fibers::TEST.try_wait(app, &quiesced, 1).expect("progress");
                fibers::TEST.try_wait(app, &retired, 1).expect("progress");
            });
            let held = !source.has_room();
            let _ = attempt.cancel();
            assert!(held, "terminal attempt lease");
            output.expect("application lifecycle");
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(matches!(reports.events(), Ok([])), "{reports:?}");
    assert!(matches!(audit.values(),
        Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
    ));
    assert_eq!((conn.hits(), quiesced.hits(), retired.hits()), (1, 1, 1));
    assert_eq!(checks.get(), 2);
    let stream = server
        .accept_for(GUARD)
        .expect("accept held peer")
        .expect("connected peer");
    stream.read_wait(Some(GUARD)).expect("peer read deadline");
    assert_eq!(stream.read(&mut [0]).expect("wait for close"), 0);
}
