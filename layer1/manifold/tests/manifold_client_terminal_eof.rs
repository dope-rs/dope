use {
    crate::common::{
        manifold::{
            client::{
                Report,
                switch::{
                    eof::{self, Stages, decode},
                    terminal::{Eof, Terminal},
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
        executor::{Build as _, session::Session},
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
        fibers,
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

#[test]
fn eof_retries_finish() {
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
            let audit = Rc::new(Report::default());

            let setup = Connector::<1>::new(
                peer.addr(),
                Duration::from_millis(10),
                Duration::from_millis(50),
            );
            let (config, plan, catalog) = setup
                .prepare::<KeyTag<0>, Bundle<Tcp, wire::Identity, Balanced>>()
                .expect("prepare actual client layout");

            {
                let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
                let output = ().run(
                    config,
                    (),
                    (),
                    &mut reports,
                    |(), _, session| {
                        let app = eof::Eof {
                            target: Cell::new(None),
                            audit: Rc::clone(&audit),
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
                            deferred: None,
                        };

                        let host = Connector::build::<
                            KeyTag<0>,
                            _,
                            Bundle<Tcp, wire::Identity, Balanced>,
                        >(plan, catalog, app, session.driver())
                        .expect("native preparation");
                        Session::run_for(session, host, Duration::from_secs(2), |case| {
                            fibers::TEST.try_wait(case, &blocked, 1).expect("progress");
                            fibers::TEST.try_wait(case, &commit, 1).expect("progress");
                            fibers::TEST.try_wait(case, &settled, 1).expect("progress");
                            fibers::TEST.try_wait(case, &closed, 1).expect("progress");
                        })
                        .expect("application lifecycle")
                    },
                    |native| native.expect("native lifecycle"),
                );
                assert!(matches!(reports.events(), Ok([])), "{reports:?}");
                output
            };

            assert!(matches!(audit.values(),
                Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
            ));
            assert_eq!(
                [blocked.hits(), commit.hits(), settled.hits(), closed.hits()],
                [1; 4]
            );
            assert_eq!(phase.get(), 4);
            assert_eq!(parses.get(), 1);
            assert_eq!(finishes.get(), 2);
            assert!(matches!(peer.finish(), Ok(Ok(_))), "finish terminal peer");
        },
    )
    .expect("spawn terminal peer");
}

#[test]
fn eof_waits_and_cancels() {
    for cancel in [
        None,
        Some(Reason::Timeout(deadline::Kind::Lifetime)),
        Some(Reason::Local(LocalOrigin::RuntimeShutdown)),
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
                let waiting = signals::Gate::new();
                let release = signals::Gate::new();
                let closed = signals::Gate::new();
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
                    .expect("prepare blocked EOF client");
                {
                    let mut reports = Reports::new(config, [<KeyTag<0> as Tag>::ROUTE]);
                    let output = ().run(
                        config,
                        (),
                        (),
                        &mut reports,
                        |(), _, session| {
                            let app = eof::Eof {
                                target: Cell::new(None),
                                audit: Rc::clone(&audit),
                                decode: decode::Decode {
                                    parses,
                                    finishes: finishes.clone(),
                                },
                                phase: phase.clone(),
                                stages: Stages {
                                    blocked: blocked.clone(),
                                    commit: signals::Gate::new(),
                                    settled: signals::Gate::new(),
                                    closed: closed.clone(),
                                },
                                deferred: Some(eof::Deferred {
                                    waiting: waiting.clone(),
                                    release: release.clone(),
                                    cancel,
                                }),
                            };

                            let host = Connector::build::<
                                KeyTag<0>,
                                _,
                                Bundle<Tcp, wire::Identity, Balanced>,
                            >(
                                plan, catalog, app, session.driver()
                            )
                            .expect("native preparation");
                            let now = session.driver().driver_ref().clock().now();
                            Session::run_at(
                                session,
                                host,
                                now.into(),
                                Duration::from_secs(2),
                                |app| {
                                    app.drive_on(
                                        (Deadline::from(now), GUARD),
                                        Until(|| blocked.hits() >= 1),
                                    )
                                    .expect("blocked EOF reaches a fixed point");
                                    assert_eq!(waiting.hits(), 1, "blocked connection became idle");
                                    assert_eq!(finishes.get(), 1);
                                    assert_eq!(closed.hits(), 0);
                                    if cancel != Some(Reason::Local(LocalOrigin::RuntimeShutdown)) {
                                        let at = if cancel.is_none() {
                                            release.hit();
                                            now.into()
                                        } else {
                                            now.clamp_add(lifetime.get())
                                        };
                                        app.drive_on((at, GUARD), Until(|| closed.hits() >= 1))
                                            .expect("blocked EOF connection closed");
                                    }
                                },
                            )
                            .expect("application lifecycle")
                        },
                        |native| native.expect("native lifecycle"),
                    );
                    assert!(matches!(reports.events(), Ok([])), "{reports:?}");
                    output
                };
                assert!(matches!(audit.values(),
                    Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
                ));
                assert_eq!(closed.hits(), 1);
                assert_eq!(finishes.get(), if cancel.is_none() { 2 } else { 1 });
                assert_eq!(phase.get(), if cancel.is_none() { 4 } else { 1 });
                assert!(matches!(peer.finish(), Ok(Ok(_))));
            },
        )
        .expect("spawn blocked EOF peer");
    }
}

#[test]
fn eof_commits_then_settles() {
    for (split, excess) in [(true, false), (true, true), (false, false), (false, true)] {
        let listener =
            peer::TcpAcceptor::bind(([127, 0, 0, 1], 0).into()).expect("bind terminal peer");
        let terminal = Terminal::new(Eof {
            conn: signals::LocalGate::new(),
            partial: signals::LocalGate::new(),
            full: signals::LocalGate::new(),
            reason: if excess {
                Reason::Ingress(receive::Failure::ParseCapacity)
            } else {
                Reason::Remote
            },
        });
        let conn = terminal.input.conn.handle();
        let partial = terminal.input.partial.handle();
        let full = terminal.input.full.handle();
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
            let output = ().run(
                config,
                (),
                (),
                &mut reports,
                |(), _, session| {
                    let host = Connector::build::<
                        KeyTag<0>,
                        _,
                        Bundle<Tcp, wire::Identity, Balanced>,
                    >(plan, catalog, app, session.driver())
                    .expect("native preparation");
                    Session::run_for(session, host, Duration::from_secs(2), |case| {
                        fibers::TEST.try_wait(case, &conn, 1).expect("progress");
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
                            fibers::TEST.try_wait(case, &partial, 1).expect("progress");
                            stream.write_all(b"T").expect("fill terminal input");
                        } else {
                            stream.write_all(b"TT").expect("write full terminal input");
                        }
                        fibers::TEST.try_wait(case, &full, 1).expect("progress");
                        if !split {
                            assert_eq!(partial.hits(), 0, "first input fills the limit");
                        }
                        if excess {
                            stream.write_all(b"X").expect("exceed terminal capacity");
                        } else {
                            stream.shutdown(Shutdown::Write).expect("terminal EOF");
                            fibers::TEST.try_wait(case, &commit, 1).expect("progress");
                            fibers::TEST.try_wait(case, &settled, 1).expect("progress");
                        }
                        fibers::TEST.try_wait(case, &closed, 1).expect("progress");
                        stream
                    })
                    .expect("application lifecycle")
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(matches!(reports.events(), Ok([])), "{reports:?}");
            output
        };

        assert!(matches!(audit.values(),
            Ok((faults, [Some(0), Some(0)])) if faults.is_empty()
        ));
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
