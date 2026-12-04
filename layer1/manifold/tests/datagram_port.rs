use {
    crate::common::{
        manifold::datagram::{
            handler,
            owners::{Owners, Reinstall},
        },
        scenario::{self, app::Empty},
    },
    dope_core::{
        driver::{
            route::{FrameworkTag, KeyTag, Tag, kind, lease},
            settings,
        },
        executor::{Build as _, drive, session::Session},
        io::socket::install,
    },
    dope_manifold::{
        app::creation,
        network::datagram::{RejectCause, plan},
    },
    dope_test::{
        fibers,
        harness::signals::{Gate, Progress as _},
        reclaim::Reports,
    },
    o3::base::{marker::ThreadBound, num::Epoch},
    std::{
        cell::Cell,
        net::{Ipv4Addr, UdpSocket},
        num::NonZero,
        time::Duration,
    },
};

pub mod common;

#[test]
fn binds_concurrently() {
    let errors = Cell::new(Vec::new());
    let received = Gate::new();
    let in_use = dope_core::Errno::try_from(libc::EADDRINUSE).expect("errno");
    (0..5)
        .find_map(|_| {
            let addr = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
                .expect("reserve ephemeral port")
                .local_addr()
                .expect("reserved address");
            assert_ne!(addr.port(), 0);
            let config = scenario::Runtime::quic::<4096, 2048>().config();
            let mut events1 = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

            let result = ().run(
                config,
                (),
                (),
                &mut events1,
                |(), _, first| {
                    let endpoint =
                        handler::Handler::idle(received.clone(), addr, &errors, first.driver())?;
                    let result = Session::run_for(first, endpoint, Duration::from_secs(2), |_| {
                        let config = scenario::Runtime::quic::<4096, 2048>().config();
                        let mut events2 =
                            Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

                        ().run(
                            config,
                            (),
                            (),
                            &mut events2,
                            |(), _, second| {
                                let endpoint = handler::Handler::idle(
                                    received.clone(),
                                    addr,
                                    &errors,
                                    second.driver(),
                                )
                                .expect("SO_REUSEPORT must permit a second live bind");
                                assert_eq!(endpoint.local_addr(), addr);
                                let result = Session::run_for(
                                    second,
                                    endpoint,
                                    Duration::from_secs(2),
                                    |_| {},
                                );
                                assert_eq!(errors.take(), []);
                                assert!(result.is_ok(), "second endpoint teardown");
                            },
                            |native| native.expect("native lifecycle"),
                        );
                        assert!(
                            events2.events().expect("reclaim validation").is_empty(),
                            "unexpected reclaimed operations: {events2:?}"
                        );
                    });
                    assert_eq!(errors.take(), []);
                    assert!(result.is_ok(), "first endpoint teardown");
                    Ok(())
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(
                events1.events().expect("reclaim validation").is_empty(),
                "unexpected reclaimed operations: {events1:?}"
            );

            match result {
                Ok(()) => Some(()),
                Err(error) => {
                    assert!(
                        matches!(error, creation::Error::Binding(dope_net::BindingError::Bootstrap(
                    install::Error::System { operation: install::Operation::Bind, fault }
                )) if fault == in_use)
                    );
                    None
                }
            }
        })
        .expect("ephemeral port reservation raced on every attempt");
    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}

#[test]
fn finish_reuses_slot() {
    let errors = Cell::new(Vec::new());
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_domains(settings::Domain::fixed::<8>());
    let received = Gate::new();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            for _ in 0..8 {
                let endpoint = {
                    let driver = session.driver();
                    handler::Handler::idle(
                        received.clone(),
                        (Ipv4Addr::LOCALHOST, 0).into(),
                        &errors,
                        driver,
                    )
                    .expect("fixed slot must be reclaimed")
                };
                let result = Session::run_for(session, endpoint, Duration::from_secs(2), |_| {});
                assert_eq!(errors.take(), []);
                assert!(result.is_ok(), "endpoint teardown");
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports.events().expect("reclaim validation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}

#[test]
fn reinstall_keeps_identity() {
    let errors = Cell::new(Vec::new());
    let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("peer socket");
    let addr = peer.local_addr().expect("peer address");
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_domains(settings::Domain::fixed::<3>());
    let received = Cell::new(Vec::new());
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let send = plan::Config::new(2, 2, 1).expect("send bounds");
            let mut queued = Vec::new();
            let mut flights = Vec::new();
            {
                let driver = session.driver();
                let prepared = plan::Plan::<KeyTag<0>>::new(send)
                    .prepare::<Vec<u8>>(driver)
                    .expect("endpoint preparation");
                let endpoint = prepared
                    .bind((Ipv4Addr::LOCALHOST, 0).into(), driver)
                    .expect("endpoint bind");
                let mut endpoint = Box::pin(endpoint);
                for byte in [1, 2] {
                    let socket = endpoint.as_mut();
                    queued.push(
                        socket
                            .queue_to(vec![byte], addr)
                            .ok()
                            .expect("unsubmitted payload"),
                    );
                }
            }
            assert!(
                Session::run_for(session, Empty {}, Duration::from_secs(2), |_| {}).is_ok(),
                "uninstalled endpoint retirement"
            );

            for _ in 0..2 {
                let settled = Gate::new();
                let endpoint = {
                    let driver = session.driver();
                    handler::Handler::bind(
                        plan::Plan::<KeyTag<0>>::new(send)
                            .prepare(driver)
                            .expect("endpoint preparation"),
                        (Ipv4Addr::LOCALHOST, 0).into(),
                        handler::State::Reinstallation(Reinstall {
                            addr,
                            queued: &mut queued,
                            flights: &mut flights,
                            received: &received,
                            current: Owners {
                                queued: None,
                                flight: None,
                            },
                            settled: settled.clone(),
                        }),
                        &errors,
                        driver,
                    )
                    .expect("reinstalled endpoint")
                };
                let result = Session::run_for(session, endpoint, Duration::from_secs(2), |app| {
                    let progress = fibers::TEST.try_wait(app, &settled, 1);
                    assert_eq!(errors.take(), []);
                    progress.expect("send completion");
                });
                assert_eq!(errors.take(), []);
                assert!(result.is_ok(), "endpoint retirement");
            }
        },
        |native| native.expect("native lifecycle"),
    );
    reports.events().expect("reclaim validation");
    assert!(
        received.take().is_empty(),
        "reinstalled endpoint received input"
    );
}

#[test]
fn retains_exhaustion() {
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            {
                let driver = session.driver();
                let owner = lease::Owner::<KeyTag<0>>::try_reserve(driver)
                    .expect("route reservation")
                    .commit();
                owner.advance_to(Some(Epoch::new(NonZero::<u64>::MAX, ThreadBound::NEW)));
                owner.release(driver);
            }
            for last in [true, false] {
                {
                    let driver = session.driver();
                    let send = plan::Config::new(2, 2, 1).expect("send bounds");
                    let endpoint = plan::Plan::<KeyTag<0>>::new(send)
                        .prepare::<Vec<u8>>(driver)
                        .expect("endpoint preparation")
                        .bind((Ipv4Addr::LOCALHOST, 0).into(), driver)
                        .expect("endpoint bind");
                    let mut endpoint = Box::pin(endpoint);
                    let mut socket = endpoint.as_mut();
                    let addr = (Ipv4Addr::LOCALHOST, 9).into();
                    let first = socket.as_mut().queue_to(vec![1], addr);
                    if last {
                        assert!(first.is_ok(), "last identity must remain usable");
                    } else {
                        assert!(matches!(
                            first.map_err(|rejected| rejected.into_parts().1),
                            Err(RejectCause::IdentityExhausted)
                        ));
                    }
                    assert!(matches!(
                        socket
                            .queue_to(vec![2], addr)
                            .map_err(|rejected| rejected.into_parts().1),
                        Err(RejectCause::IdentityExhausted)
                    ));
                }
                assert!(
                    Session::run_for(session, Empty {}, Duration::from_secs(2), |_| {}).is_ok(),
                    "uninstalled endpoint retirement"
                );
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(reports.events().expect("reclaim validation").is_empty());
}

#[test]
fn shutdown_reaps_slot() {
    let errors = Cell::new(Vec::new());
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_domains(settings::Domain::fixed::<2>());
    let received = Gate::new();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run( config, (), (), &mut reports, |(), _, session| {
        let endpoint = {
            let driver = session.driver();
            handler::Handler::idle(received.clone(), (Ipv4Addr::LOCALHOST, 0).into(), &errors, driver)
                .expect("first endpoint bind failed")
        };
        let result = Session::run_for(session, endpoint, Duration::ZERO, |_| {});
        assert_eq!(errors.take(), []);
        assert!(
            matches!(result, Err(dope_core::executor::session::Error::Quiesce { output: (), drive, disarm: None })
                    if matches!(drive, drive::Error::QuiescenceTimeout))
        );

        let endpoint = {
            let driver = session.driver();
            handler::Handler::idle(received.clone(), (Ipv4Addr::LOCALHOST, 0).into(), &errors, driver)
                .expect("forced endpoint must release its only fixed slot")
        };
        let result = Session::run_for(session, endpoint, Duration::from_secs(2), |_| {});
assert_eq!(errors.take(), []);
assert!(result.is_ok(), "endpoint teardown");
    }, |native| native.expect("native lifecycle"));
    assert!(
        reports.events().expect("reclaim validation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );

    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}
