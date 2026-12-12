use dope_test::harness::Executor;
use {
    crate::common::{
        manifold::{
            client::{
                Report,
                switch::{
                    eof::{self, Stages, decode},
                    terminal::Eof,
                },
            },
            root::Until,
        },
        scenario::case::Connector,
    },
    dope_core::{
        driver::{
            route::{KeyTag, Tag},
            schedule::clock::Deadline,
        },
        executor::session::PROPAGATE,
    },
    dope_manifold::{
        app::{env::Bundle, receive},
        client::{
            close::{LocalOrigin, Reason},
            deadline,
        },
        network::wire,
        timing::Balanced,
    },
    dope_net::tcp::Tcp,
    dope_test::{
        harness::{
            GUARD, peer,
            signals::{self, Progress as _},
        },
        reclaim::Reports,
    },
    o3::base::time::Positive,
    std::{cell::Cell, net::Shutdown, rc::Rc, time::Duration},
};

pub mod common;
use dope_test::fibers::Reach as _;

#[test]
fn eof_retry_and_cancel() {
    for (defer, cancel) in [
        (false, None),
        (true, None),
        (true, Some(Reason::Timeout(deadline::Kind::Lifetime))),
        (true, Some(Reason::Local(LocalOrigin::RuntimeShutdown))),
    ] {
        peer::TcpScript::with(
            |stream| {
                stream.write_all(b"T")?;
                stream.shutdown(Shutdown::Write)?;
                stream.read_to_end(&mut Vec::new())
            },
            |peer| {
                let parses = Rc::new(Cell::new(0));
                let finishes = Rc::new(Cell::new(0));
                let phase = Rc::new(Cell::new(0));
                let blocked = signals::Gate::new();
                let commit = signals::Gate::new();
                let settled = signals::Gate::new();
                let closed = signals::Gate::new();
                let deferred = defer.then(|| eof::Deferred {
                    waiting: signals::Gate::new(),
                    release: signals::Gate::new(),
                    cancel,
                });
                let audit = Rc::new(Report::default());
                let setup = Connector::<1>::new(
                    peer.addr(),
                    Duration::from_millis(10),
                    Duration::from_millis(50),
                );
                let lifetime = Positive::from_millis::<250>();
                let setup = if matches!(cancel, Some(Reason::Timeout(_))) {
                    setup.lifetime(lifetime)
                } else {
                    setup
                };
                let (config, plan, catalog) = setup
                    .prepare::<KeyTag<0>, Bundle<Tcp, wire::Identity, Balanced>>()
                    .expect("prepare EOF client");
                Executor::audit(
                    config,
                    [<KeyTag<0> as Tag>::ROUTE],
                    |session, domains, seed| {
                        let app = audit.case(eof::Eof {
                            target: Cell::new(None),
                            decode: decode::Decode {
                                parses: parses.clone(),
                                finishes: finishes.clone(),
                            },
                            phase: phase.clone(),
                            stages: Stages {
                                blocked: blocked.clone(),
                                commit: commit.clone(),
                                settled: settled.clone(),
                                closed: closed.clone(),
                            },
                            deferred: deferred.clone(),
                        });
                        let host = Connector::build::<
                            KeyTag<0>,
                            _,
                            Bundle<Tcp, wire::Identity, Balanced>,
                        >(
                            plan,
                            catalog,
                            app,
                            session.driver(),
                            common::route(seed),
                            domains,
                        )
                        .expect("native preparation");
                        if let Some(wait) = &deferred {
                            let now = session.driver().driver_ref().clock().now();
                            PROPAGATE
                                .run(session, host, (now.into(), Duration::from_secs(2)), |app| {
                                    app.drive(
                                        (Deadline::from(now), GUARD),
                                        Until(|| blocked.hits() >= 1),
                                    )
                                    .expect("blocked EOF reaches a fixed point");
                                    assert_eq!(
                                        wait.waiting.hits(),
                                        1,
                                        "blocked connection became idle"
                                    );
                                    assert_eq!(finishes.get(), 1);
                                    assert_eq!(closed.hits(), 0);
                                    if cancel != Some(Reason::Local(LocalOrigin::RuntimeShutdown)) {
                                        let at = if cancel.is_none() {
                                            wait.release.hit();
                                            now.into()
                                        } else {
                                            now.clamp_add(lifetime.get())
                                        };
                                        app.drive((at, GUARD), Until(|| closed.hits() >= 1))
                                            .expect("blocked EOF connection closed");
                                    }
                                })
                                .expect("application lifecycle");
                        } else {
                            PROPAGATE
                                .run(session, host, Duration::from_secs(2), |case| {
                                    for gate in [&blocked, &commit, &settled, &closed] {
                                        case.reach(gate, 1);
                                    }
                                })
                                .expect("application lifecycle");
                        }
                    },
                );
                audit.assert_idle();
                assert_eq!(closed.hits(), 1);
                assert_eq!(finishes.get(), if cancel.is_none() { 2 } else { 1 });
                assert_eq!(phase.get(), if cancel.is_none() { 4 } else { 1 });
                if !defer {
                    assert_eq!([blocked.hits(), commit.hits(), settled.hits()], [1; 3]);
                    assert_eq!(parses.get(), 1);
                }
                assert!(matches!(peer.finish(), Ok(Ok(_))));
            },
        )
        .expect("spawn EOF peer");
    }
}

#[test]
fn eof_commits_then_settles() {
    for (split, excess) in [(true, false), (true, true), (false, false), (false, true)] {
        let listener =
            peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind terminal peer");
        let terminal = Eof::new(if excess {
            Reason::Ingress(receive::Failure::ParseCapacity)
        } else {
            Reason::Remote
        });
        let conn = terminal.conn.handle();
        let [partial, full] = terminal.received.each_ref().map(signals::LocalGate::handle);
        let commit = terminal.commit.handle();
        let settled = terminal.settled.handle();
        let closed = terminal.closed.handle();
        let audit = &terminal.audit;

        let setup = Connector::<1>::new(
            listener.local_addr().expect("terminal peer address"),
            Duration::from_millis(10),
            Duration::from_millis(50),
        );
        let app = &terminal;
        let (config, plan, catalog) = setup
            .prepare::<KeyTag<0>, Bundle<Tcp, wire::Identity, Balanced>>()
            .expect("prepare actual client layout");

        let stream = {
            let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
            let output = Executor((), config)
                .try_run(&mut reports, |session, domains, seed| {
                    let host =
                        Connector::build::<KeyTag<0>, _, Bundle<Tcp, wire::Identity, Balanced>>(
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
                            let stream = listener
                                .accept_for(GUARD)
                                .expect("accept terminal peer")
                                .expect("connected terminal peer");
                            stream.set_nodelay(true).expect("terminal nodelay");
                            stream
                                .read_wait(Some(GUARD))
                                .expect("terminal read deadline");
                            stream
                                .write_wait(Some(GUARD))
                                .expect("terminal write deadline");
                            if split {
                                stream.write_all(b"T").expect("write terminal input");
                                case.reach(&partial, 1);
                                stream.write_all(b"T").expect("fill terminal input");
                            } else {
                                stream.write_all(b"TT").expect("write full terminal input");
                            }
                            case.reach(&full, 1);
                            if !split {
                                assert_eq!(partial.hits(), 0, "first input fills the limit");
                            }
                            if excess {
                                stream.write_all(b"X").expect("exceed terminal capacity");
                            } else {
                                stream.shutdown(Shutdown::Write).expect("terminal EOF");
                                case.reach(&commit, 1);
                                case.reach(&settled, 1);
                            }
                            case.reach(&closed, 1);
                            stream
                        })
                        .expect("application lifecycle")
                })
                .expect("native lifecycle");
            reports.assert_empty();
            output
        };

        audit.assert_idle();
        let accepted = u32::from(!excess);
        assert_eq!(
            [commit.hits(), settled.hits(), closed.hits()],
            [accepted, accepted, 1]
        );
        assert_eq!(full.hits(), 1 + u32::from(excess));
        assert_eq!(terminal.phase.get(), if excess { 0 } else { 3 });
        stream
            .read_to_end(&mut Vec::new())
            .expect("wait for terminal connection close");
    }
}
