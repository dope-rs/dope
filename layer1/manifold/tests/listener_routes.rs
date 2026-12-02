pub mod common;

use std::{rc::Rc, time::Duration};

use common::{
    manifold::listener::trace::{self, App, Connect as _, One},
    scenario::case::listener::Listener,
};
use dope_core::executor::session;
use dope_core::{
    driver::{
        route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
        settings::{Resource as _, claim::Needs},
    },
    io::{
        Reclaimed,
        event::{batch::Flow, net::accept},
        socket::Backlog,
    },
};
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{
        env::{Bundle, quota::PerIp},
        receive::Borrowed,
    },
    network::listener::{self, topology::Layout},
    timing::Throughput,
};
use dope_net::tcp::Tcp;
use dope_test::{
    fibers::Wait,
    harness::{
        peer::Peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};

#[test]
fn local_slots_reuse() {
    for (per_ip, burst) in [
        (PerIp::UNLIMITED, false),
        (PerIp::fixed::<1>(), false),
        (PerIp::UNLIMITED, true),
    ] {
        let first = Rc::new(trace::Trace::default());
        let second = Rc::new(trace::Trace::default());
        let accepted = [Gate::new(), Gate::new()];
        let left = Layout::<KeyTag<0>, Borrowed>::new(Capacity::fixed::<1>());
        let right = Layout::<KeyTag<1>, Borrowed>::new(Capacity::fixed::<1>());
        let needs = left.include_in(Needs::new()).expect("first route");
        let settings = right
            .include_in(needs)
            .expect("second route")
            .resolve::<Throughput>()
            .expect("listener resources");
        let runtime = settings;
        let mut reports = Reports::<_>::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        dope_test::run_with(runtime, (), (), &mut reports, |(), _, session| {
            let mut config = One::config();
            config.per_ip = Some(per_ip);
            if burst {
                config.backlog = Backlog::fixed::<4>();
            }
            let hash = dope_runtime::random::HashState::new(
                session.driver(),
                listener::Domain::for_listener(0),
            );
            let left_watch = listener::Watch::new();
            let prepared =
                listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                    config, Identity,
                )
                .prepare::<_, _, _>(hash, session.driver())
                .expect("first listener");
            let left = prepared
                .build(
                    App {
                        trace: first.clone(),
                        gate: accepted[0].clone(),
                        observe: trace::check,
                    },
                    &left_watch,
                    session.driver(),
                )
                .expect("bind prepared first listener");
            let a = left.local_addr();
            let hash = dope_runtime::random::HashState::new(
                session.driver(),
                listener::Domain::for_listener(1),
            );
            let mut config = One::config();
            config.per_ip = Some(per_ip);
            let app = App {
                trace: second.clone(),
                gate: accepted[1].clone(),
                observe: trace::check,
            };
            let right_watch = listener::Watch::new();
            let prepared =
                listener::Install::<KeyTag<1>, Bundle<Tcp, Identity, Throughput>, _>::new(
                    config, Identity,
                )
                .prepare::<_, _, _>(hash, session.driver())
                .expect("second listener");
            let right = prepared
                .build(app, &right_watch, session.driver())
                .expect("second listener");

            let b = right.local_addr();
            session
                .with_quiesce(
                    trace::Pair {
                        first: left,
                        second: right,
                    },
                    Duration::from_secs(2),
                    |host| {
                        let held = Peer::at(a).try_connect().expect("first peer");
                        let extra = burst.then(|| a.connect_n(2).expect("burst peers"));
                        let waiting =
                            burst.then(|| Peer::at(b).try_connect().expect("queued second peer"));
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(host, &accepted[0], 1)
                                .expect("first accept"),
                            Wait::Reached
                        );
                        let peer = waiting
                            .unwrap_or_else(|| Peer::at(b).try_connect().expect("second peer"));
                        if let Some(extra) = extra {
                            for peer in extra {
                                Peer::try_reset(peer).expect("surplus reset");
                            }
                            Peer::try_reset(peer).expect("second reset");
                            drop(held);
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(host, &first.closed, 1)
                                    .expect("first close"),
                                Wait::Reached
                            );
                            let want = accepted[1].hits();
                            if want != 0 {
                                assert_eq!(
                                    dope_test::fibers::TEST
                                        .try_wait(host, &second.closed, want)
                                        .expect("second close"),
                                    Wait::Reached
                                );
                            }
                            let peer = Peer::at(a).try_connect().expect("first recovery");
                            peer.write_all(b"first").expect("first data");
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(host, &first.received, 1)
                                    .expect("first receive"),
                                Wait::Reached
                            );
                            let peer = Peer::at(b).try_connect().expect("second recovery");
                            peer.write_all(b"second").expect("second data");
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(host, &second.received, 1)
                                    .expect("second receive"),
                                Wait::Reached
                            );
                            return;
                        }
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(host, &accepted[1], 1)
                                .expect("second accept"),
                            Wait::Reached
                        );
                        assert_eq!(first.closed.hits(), 0);
                        drop(peer);
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(host, &second.closed, 1)
                                .expect("second close"),
                            Wait::Reached
                        );
                        let peer = Peer::at(b).try_connect().expect("reused peer");
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(host, &accepted[1], 2)
                                .expect("reuse accept"),
                            Wait::Reached
                        );
                        assert_eq!(first.closed.hits(), 0);
                        drop(peer);
                        assert_eq!(
                            dope_test::fibers::TEST
                                .try_wait(host, &second.closed, 2)
                                .expect("reuse close"),
                            Wait::Reached
                        );
                        drop(held);
                    },
                )
                .expect("both listeners retire");
        });
        if burst {
            assert!(reports.events().expect("reclamation").iter().all(|event| {
                matches!(event, Reclaimed::AcceptRoute {
                    cause: accept::Failure::Syscall(error), flow: Flow::Last, ..
                } if error.code().get() == 23)
            }));
        } else {
            assert!(reports.events().expect("reclamation").is_empty());
            assert_eq!((first.accepted.get(), second.accepted.get()), (1, 2));
            assert_eq!((first.closed.hits(), second.closed.hits()), (1, 2));
        }
    }
}

#[test]
fn installed_control_retains_accept_failure() {
    use std::{
        net::{SocketAddr, TcpListener},
        ops::ControlFlow,
        os::fd::AsFd as _,
    };

    use common::manifold::listener::accept_error as fixture;
    use dope_core::executor::{drive, task::Ready};
    use dope_core::{
        Backend, Errno,
        dope_sys::io::socket::{How, Socket as _},
    };
    use dope_manifold::network::listener::{AcceptError, ExecutionError};
    use dope_test::harness::GUARD;

    let expected = AcceptError::Completion(accept::Failure::Syscall(Errno::INVALID_ARGUMENT));
    for (per_ip, retiring, timeout) in [
        (None, false, false),
        (None, true, false),
        (Some(PerIp::fixed::<1>()), true, false),
        (None, false, true),
    ] {
        let fault =
            TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0))).expect("listener address");
        let bound = fault.try_clone().expect("listener fault descriptor");
        let config = listener::config::Prepared {
            connections: Capacity::fixed::<1>(),
            direct_flights: listener::config::Flights::Minimum,
            bind: fault.local_addr().expect("bound address"),
            backlog: Backlog::fixed::<1>(),
            stream: Default::default(),
            per_ip,
            transport: Default::default(),
            egress: Default::default(),
        };
        let app = App {
            trace: Rc::new(trace::Trace::default()),
            gate: Gate::new(),
            observe: trace::check,
        };
        let runtime =
            dope_core::driver::settings::claim::Needs::from_tree(
                &Layout::<KeyTag<0>, Borrowed>::new(config.connections()),
            )
            .expect("listener resources")
            .resolve::<Throughput>()
            .expect("listener resources");
        let result = dope_test::run_with(runtime, (), (), &mut (), |(), _, session| {
            let install = listener::Install::<KeyTag<0>, fixture::Env, _>::new(config, Identity)
                .with_bound(Some(bound));
            let hash = dope_runtime::random::HashState::new(
                session.driver(),
                listener::Domain::for_listener(0),
            );
            let mut watched = listener::Watch::new();
            let prepared = install.prepare::<_, _, _>(hash, session.driver())?;
            let (watch, wait) = watched.split();
            let host = prepared.build(app, watch, session.driver())?;
            let shutdown = Backend::shutdown::<Errno>(fault.as_fd(), How::READ);
            if std::env::consts::OS == "macos" {
                assert_eq!(
                    shutdown,
                    Err(Errno::try_from(libc::ENOTCONN).expect("not connected errno"))
                );
            } else {
                shutdown.expect("stop native listener");
            }

            if !retiring && !timeout && std::env::consts::OS != "macos" {
                let completed = session.with_app(host, |app| app.drive_until(wait));
                let result = watch.finish(completed);
                assert!(matches!(
                    result,
                    Ok(Err(ExecutionError::Accept { cause, drive: None })) if cause == expected,
                ));
                return Ok::<(), dope_manifold::app::creation::Error>(());
            }
            let completed = session.with_quiesce(
                host,
                if timeout && std::env::consts::OS != "macos" {
                    Duration::ZERO
                } else {
                    GUARD
                },
                |app| {
                    if std::env::consts::OS == "macos" {
                        assert_eq!(watch.error(), None);
                        return Ok(ControlFlow::Continue(()));
                    }
                    if retiring {
                        app.drive_for(GUARD, Ready::new(()))
                            .expect("arm accept before shutdown");
                        assert_eq!(watch.error(), None);
                        Ok(ControlFlow::Continue(()))
                    } else {
                        assert_eq!(
                            app.drive_for(GUARD, wait).expect("terminal accept"),
                            expected
                        );
                        app.drive_for(Duration::ZERO, Ready::new(()))
                            .map(ControlFlow::Continue)
                    }
                },
            );
            match watch.finish(completed) {
                Ok(Err(ExecutionError::Accept { cause, drive: None })) if !timeout => {
                    assert_eq!(cause, expected);
                }
                Err(session::Error::Quiesce {
                    output:
                        Err(ExecutionError::Accept {
                            cause,
                            drive: Some(drive::Error::Timeout),
                        }),
                    drive: drive::Error::QuiescenceTimeout,
                    disarm: None,
                }) if timeout => assert_eq!(cause, expected),
                Ok(Ok(())) if std::env::consts::OS == "macos" => {}
                result => panic!("listener outcome: {result:?}"),
            }
            Ok(())
        });
        result.expect("listener");
    }
}

#[test]
fn burst_recovers() {
    let trace = Rc::new(trace::Trace::default());
    let gate = Gate::new();
    let scenario_listener =
        Listener::<Borrowed>::new::<1>(Default::default()).per_ip(PerIp::UNLIMITED);
    let (scenario_application, scenario_wire) = (
        App {
            trace: trace.clone(),
            gate: gate.clone(),
            observe: trace::check,
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .settings::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    let (result, reports) = {
        let mut scenario_reports = dope_test::reclaim::Reports::new(
    scenario_runtime, [<dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE],
);
        let scenario_result = dope_test::run_with(
            scenario_runtime,
            (),
            (),
            &mut scenario_reports,
            |(), _, session| {
                let scenario_install = scenario_listener
                    .into_install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>(scenario_wire);
                let scenario_hash = dope_runtime::random::HashState::new(
                    session.driver(),
                    dope_manifold::network::listener::Domain::for_listener(
                        <KeyTag<0> as dope_core::driver::route::App>::ID.raw(),
                    ),
                );
                let scenario_watch = dope_manifold::network::listener::Watch::new();
                let scenario_prepared = scenario_install
                    .prepare::<_, _, _>(scenario_hash, session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                let scenario_native = scenario_prepared
                    .build(scenario_application, &scenario_watch, session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                session
                    .with_quiesce(
                        scenario_native,
                        std::time::Duration::from_secs(2),
                        |scenario_app| {
                            let case = scenario_app;

                            let held = Peer::at(case.inspect().local_addr())
                                .try_connect()
                                .expect("first peer");
                            let extra = Peer::at(case.inspect().local_addr())
                                .try_connect()
                                .expect("burst peer");
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(case, &gate, 1)
                                    .expect("first accept"),
                                Wait::Reached
                            );
                            Peer::try_reset(extra).expect("surplus reset");
                            drop(held);
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(case, &trace.closed, 1)
                                    .expect("first close"),
                                Wait::Reached
                            );
                            let peer = Peer::at(case.inspect().local_addr())
                                .try_connect()
                                .expect("recovery peer");
                            peer.write_all(b"recovered").expect("recovery data");
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(case, &trace.received, 1)
                                    .expect("recovery receive"),
                                Wait::Reached
                            );
                        },
                    )
                    .map_err(crate::common::scenario::case::Failure::Application)
            },
        );
        (scenario_result, scenario_reports)
    };
    result.expect("listener run");
    assert!(
        reports.events().expect("reclamation").iter().all(|event| {
            matches!(event, Reclaimed::AcceptRoute {
                cause: accept::Failure::Syscall(error), flow: Flow::Last, ..
            } if error.code().get() == libc::ENFILE)
        }),
        "reclamation: {reports:?}"
    );
}
