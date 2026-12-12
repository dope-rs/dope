use dope_test::harness::Executor;
use {
    crate::common::{
        manifold::datagram::{
            Error, handler,
            owners::{Owners, Sequence},
        },
        scenario::{self, app::Empty},
    },
    dope_core::{
        driver::{
            life::Core,
            route::{FrameworkTag, Identity, KeyTag, Tag, kind},
            settings,
        },
        executor::{drive, session::PROPAGATE},
        io::socket::install,
    },
    dope_manifold::{app::creation, network::datagram::plan},
    dope_test::{
        fibers,
        harness::signals::{Gate, Progress as _},
        reclaim::Reports,
    },
    o3::{
        base::{cell::region, marker::ThreadBound, num::Epoch},
        buffer::resident::Domain,
    },
    std::{
        cell::Cell,
        net::{Ipv4Addr, SocketAddr, UdpSocket},
        num::NonZero,
        time::Duration,
    },
};

pub mod common;

type Pair = (Domain, Domain);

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

            let result = Executor((), config)
                .try_run(&mut events1, |first, domains, seed| {
                    let endpoint = handler::Handler::<0>::idle(
                        received.clone(),
                        addr,
                        &errors,
                        first.driver(),
                        common::route(seed),
                        domains,
                    )?;
                    let result = PROPAGATE.run(first, endpoint, Duration::from_secs(2), |_| {
                        let config = scenario::Runtime::quic::<4096, 2048>().config();
                        Executor::audit(
                            config,
                            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
                            |second, domains, seed| {
                                let endpoint = handler::Handler::<0>::idle(
                                    received.clone(),
                                    addr,
                                    &errors,
                                    second.driver(),
                                    common::route(seed),
                                    domains,
                                )
                                .expect("SO_REUSEPORT must permit a second live bind");
                                assert_eq!(endpoint.local_addr(), addr);
                                let result =
                                    PROPAGATE.run(second, endpoint, Duration::from_secs(2), |_| {});
                                assert_eq!(errors.take(), []);
                                assert!(result.is_ok(), "second endpoint teardown");
                            },
                        );
                    });
                    assert_eq!(errors.take(), []);
                    assert!(result.is_ok(), "first endpoint teardown");
                    Ok(())
                })
                .expect("native lifecycle");
            events1.assert_empty();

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

fn idle<'env: 'd, 'd, const ID: u8>(
    session: &mut Core<'env, 'd, (), Reports<1>>,
    seed: region::Seed<'d, <KeyTag<ID> as Identity>::Path>,
    domains: &'d mut Pair,
    received: &Gate,
    errors: &Cell<Vec<Error>>,
) {
    let endpoint = handler::Handler::<ID>::idle(
        received.clone(),
        (Ipv4Addr::LOCALHOST, 0).into(),
        errors,
        session.driver(),
        seed,
        domains,
    )
    .expect("fixed slot must be reclaimed");
    let result = PROPAGATE.run(session, endpoint, Duration::from_secs(2), |_| {});
    assert_eq!(errors.take(), []);
    assert!(result.is_ok(), "endpoint teardown");
}

#[test]
fn finish_reuses_slot() {
    let errors = Cell::new(Vec::new());
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let received = Gate::new();
    Executor::audit(
        config,
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |session, [a, b, c, d, e, f, g, h]: &mut [Pair; 8], seed| {
            let (routes, key) = seed.split().1.split();
            idle::<0>(session, key.rank(), a, &received, &errors);
            let (routes, key) = routes.split();
            idle::<1>(session, key.rank(), b, &received, &errors);
            let (routes, key) = routes.split();
            idle::<2>(session, key.rank(), c, &received, &errors);
            let (routes, key) = routes.split();
            idle::<3>(session, key.rank(), d, &received, &errors);
            let (routes, key) = routes.split();
            idle::<4>(session, key.rank(), e, &received, &errors);
            let (routes, key) = routes.split();
            idle::<5>(session, key.rank(), f, &received, &errors);
            let (routes, key) = routes.split();
            idle::<6>(session, key.rank(), g, &received, &errors);
            idle::<7>(session, routes.split().1.rank(), h, &received, &errors);
        },
    );
    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}

#[test]
fn keeps_identity() {
    sequence(false);
}

#[test]
fn retains_exhaustion() {
    sequence(true);
}

fn sequence(last: bool) {
    let errors = Cell::new(Vec::new());
    let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("peer socket");
    let addr = peer.local_addr().expect("peer address");
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let received = Cell::new(Vec::new());
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(
            &mut reports,
            |session, [retired, active]: &mut [Pair; 2], seed| {
                let (routes, first) = seed.split().1.split();
                let send = plan::Config::new(2, 2, 1).expect("send bounds");
                {
                    let driver = session.driver();
                    let prepared = plan::Plan::<KeyTag<0>>::new(send)
                        .prepare::<Vec<u8>>(driver, first.rank::<0>(), Epoch::INITIAL, retired)
                        .expect("endpoint preparation");
                    let endpoint = prepared
                        .bind::<false>(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), driver)
                        .expect("endpoint bind");
                    let mut endpoint = Box::pin(endpoint);
                    let [a, b] = [1, 2].map(|byte| {
                        endpoint
                            .as_mut()
                            .queue_to(vec![byte], addr)
                            .ok()
                            .expect("unsubmitted payload")
                    });
                    assert!(a != b);
                }
                assert!(
                    PROPAGATE
                        .run(session, Empty {}, Duration::from_secs(2), |_| {})
                        .is_ok(),
                    "uninstalled endpoint retirement"
                );

                let start = if last {
                    Epoch::new(NonZero::<u64>::MAX, ThreadBound::NEW)
                } else {
                    Epoch::INITIAL
                };
                {
                    let mut queued = Vec::new();
                    let mut flights = Vec::new();
                    let settled = Gate::new();
                    let endpoint = {
                        let driver = session.driver();
                        handler::Handler::<1>::bind(
                            plan::Plan::<KeyTag<1>>::new(send)
                                .prepare(driver, routes.split().1.rank::<1>(), start, active)
                                .expect("endpoint preparation"),
                            (Ipv4Addr::LOCALHOST, 0).into(),
                            handler::State::Sequence(Sequence {
                                last,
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
                        .expect("active endpoint")
                    };
                    let result = PROPAGATE.run(session, endpoint, Duration::from_secs(2), |app| {
                        let progress = fibers::TEST.try_wait(app, &settled, 2);
                        assert_eq!(errors.take(), []);
                        progress.expect("send completion");
                    });
                    assert_eq!(errors.take(), []);
                    assert!(result.is_ok(), "endpoint retirement");
                    assert_eq!(queued.len(), if last { 1 } else { 2 });
                    assert_eq!(flights.len(), queued.len());
                }
            },
        )
        .expect("native lifecycle");
    reports.events().expect("reclaim validation");
    assert!(
        received.take().is_empty(),
        "reinstalled endpoint received input"
    );
}

#[test]
fn shutdown_reaps_slot() {
    let errors = Cell::new(Vec::new());
    let config = scenario::Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let received = Gate::new();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    Executor((), config).try_run(&mut reports, |session, [a,b]: &mut [Pair;2], seed| {
        let (routes, first) = seed.split().1.split();
        let endpoint = {
            let driver = session.driver();
            handler::Handler::<0>::idle(
                received.clone(),
                (Ipv4Addr::LOCALHOST, 0).into(),
                &errors,
                driver,
                first.rank::<0>(),
                a,
            )
            .expect("first endpoint bind failed")
        };
        let result = PROPAGATE.run(session, endpoint, Duration::ZERO, |_| {});
        assert_eq!(errors.take(), []);
        assert!(
            matches!(result, Err(dope_core::executor::session::Error::Quiesce { output: (), drive, disarm: None })
                    if matches!(drive, drive::Error::QuiescenceTimeout))
        );

        let endpoint = {
            let driver = session.driver();
            handler::Handler::<1>::idle(
                received.clone(),
                (Ipv4Addr::LOCALHOST, 0).into(),
                &errors,
                driver,
                routes.split().1.rank::<1>(),
                b,
            )
            .expect("forced endpoint must release its only fixed slot")
        };
        let result = PROPAGATE.run(session, endpoint, Duration::from_secs(2), |_| {});
        assert_eq!(errors.take(), []);
        assert!(result.is_ok(), "endpoint teardown");
    }).expect("native lifecycle");
    reports.assert_empty();

    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}
