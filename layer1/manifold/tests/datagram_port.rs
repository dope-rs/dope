pub mod common;

use std::{
    cell::Cell,
    net::{Ipv4Addr, UdpSocket},
    num::NonZero,
    time::Duration,
};

use dope_core::{
    driver::{
        route::{Epoch, FrameworkTag, KeyTag, Tag, kind, lease},
        settings,
    },
    io::socket::install,
};
use dope_manifold::{
    app::creation,
    network::datagram::{RejectCause, plan},
};
use dope_core::executor::{drive, session::Completion};
use dope_test::{
    fibers,
    harness::signals::{Gate, Progress as _},
    reclaim::Reports,
};
use o3::base::marker::ThreadBound;

use crate::common::{
    manifold::datagram::{
        Idle, handler,
        owners::{Owners, Reinstallation},
    },
    scenario::{Runtime, app::Empty},
};

#[test]
fn binds_concurrently() {
    let mut finish = Completion::new();
    let received = Gate::new();
    let in_use = dope_core::Errno::try_from(libc::EADDRINUSE).expect("errno");
    (0..5)
        .find_map(|_| {
            let addr = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0))
                .expect("reserve ephemeral port")
                .local_addr()
                .expect("reserved address");
            assert_ne!(addr.port(), 0);
            let runtime = Runtime::quic::<4096, 2048>();
            let config = runtime.config();
            let mut events1 = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

            let result = dope_test::scope::Driver::new(runtime.config()).run(
                (),
                dope_test::scope::Run::new(|_, mut first| {
                    let endpoint = Idle(received.clone()).bind(addr, &mut first.driver())?;
                    let result =
                        first.with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |_| {
                            let runtime = Runtime::quic::<4096, 2048>();
                            let mut nested = Completion::new();
                            let mut events2 = Reports::<_>::new(
                                runtime.config(),
                                [<FrameworkTag<kind::Any> as Tag>::ROUTE],
                            );

                            runtime.run(
                                dope_test::scope::Run::new(|_, mut second| {
                                    let endpoint = Idle(received.clone())
                                        .bind(addr, &mut second.driver())
                                        .expect("SO_REUSEPORT must permit a second live bind");
                                    assert_eq!(endpoint.local_addr(), addr);
                                    assert!(
                                        second
                                            .with_quiesce(
                                                &mut nested,
                                                endpoint,
                                                Duration::from_secs(2),
                                                |_| {}
                                            )
                                            .is_ok(),
                                        "second endpoint teardown"
                                    );
                                }),
                                |event| events2.push(event),
                            );
                            assert!(
                                events2.events().expect("reclaim validation").is_empty(),
                                "unexpected reclaimed operations: {events2:?}"
                            );
                        });
                    assert!(result.is_ok(), "first endpoint teardown");
                    Ok(())
                }),
                |event| events1.push(event),
                crate::common::scenario::case::checked,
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
    let mut finish = Completion::new();
    let config = Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_domains(settings::Domain::fixed::<8>());
    let received = Gate::new();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            for _ in 0..8 {
                let endpoint = {
                    let mut driver = session.driver();
                    Idle(received.clone())
                        .bind((Ipv4Addr::LOCALHOST, 0).into(), &mut driver)
                        .expect("fixed slot must be reclaimed")
                };
                assert!(
                    session
                        .with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |_| {})
                        .is_ok(),
                    "endpoint teardown"
                );
            }
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(
        reports.events().expect("reclaim validation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}

#[test]
fn reinstallation_preserves_payload_identity() {
    let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("peer socket");
    let addr = peer.local_addr().expect("peer address");
    let config = Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_domains(settings::Domain::fixed::<3>());
    let mut finish = Completion::new();
    let received = Cell::new(Vec::new());
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let send = plan::Config::new(2, 2, 1).expect("send bounds");
            let mut queued = Vec::new();
            let mut flights = Vec::new();
            {
                let mut driver = session.driver();
                let prepared = plan::Plan::<KeyTag<0>>::new(send)
                    .prepare::<o3::buffer::pool::Cursor>(&mut driver)
                    .expect("endpoint preparation");
                let endpoint = prepared
                    .bind((Ipv4Addr::LOCALHOST, 0).into(), &mut driver)
                    .expect("endpoint bind");
                let mut endpoint = Box::pin(endpoint);
                for byte in [1, 2] {
                    let socket = endpoint.as_mut();
                    queued.push(
                        socket
                            .queue_vec(vec![byte], addr)
                            .ok()
                            .expect("unsubmitted payload"),
                    );
                }
            }
            assert!(
                session
                    .with_quiesce(&mut finish, Empty {}, Duration::from_secs(2), |_| {})
                    .is_ok(),
                "uninstalled endpoint retirement"
            );

            for _ in 0..2 {
                let settled = Gate::new();
                let endpoint = {
                    let mut driver = session.driver();
                    handler::Handler::bind(
                        plan::Plan::<KeyTag<0>>::new(send)
                            .prepare(&mut driver)
                            .expect("endpoint preparation"),
                        (Ipv4Addr::LOCALHOST, 0).into(),
                        handler::State::Reinstallation(Reinstallation {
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
                        &mut driver,
                    )
                    .expect("reinstalled endpoint")
                };
                assert!(
                    session
                        .with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |mut app| {
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &settled, 1)
                                    .expect("send completion"),
                                fibers::Wait::Reached
                            );
                        },)
                        .is_ok(),
                    "endpoint retirement"
                );
            }
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    reports.events().expect("reclaim validation");
    assert!(
        received.take().is_empty(),
        "reinstalled endpoint received input"
    );
}

#[test]
fn reinstallation_preserves_exhaustion() {
    let config = Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let mut finish = Completion::new();
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(config).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            {
                let mut driver = session.driver();
                let owner = lease::Owner::<KeyTag<0>>::try_reserve(&mut driver)
                    .expect("route reservation")
                    .commit();
                owner.advance_to(Some(Epoch::new(NonZero::<u64>::MAX, ThreadBound::NEW)));
                owner.release(&mut driver);
            }
            for last in [true, false] {
                {
                    let mut driver = session.driver();
                    let send = plan::Config::new(2, 2, 1).expect("send bounds");
                    let endpoint = plan::Plan::<KeyTag<0>>::new(send)
                        .prepare::<o3::buffer::pool::Cursor>(&mut driver)
                        .expect("endpoint preparation")
                        .bind((Ipv4Addr::LOCALHOST, 0).into(), &mut driver)
                        .expect("endpoint bind");
                    let mut endpoint = Box::pin(endpoint);
                    let mut socket = endpoint.as_mut();
                    let addr = (Ipv4Addr::LOCALHOST, 9).into();
                    let first = socket.as_mut().queue_vec(vec![1], addr);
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
                            .queue_vec(vec![2], addr)
                            .map_err(|rejected| rejected.into_parts().1),
                        Err(RejectCause::IdentityExhausted)
                    ));
                }
                assert!(
                    session
                        .with_quiesce(&mut finish, Empty {}, Duration::from_secs(2), |_| {})
                        .is_ok(),
                    "uninstalled endpoint retirement"
                );
            }
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(reports.events().expect("reclaim validation").is_empty());
}

#[test]
fn shutdown_reaps_slot() {
    let mut finish = Completion::new();
    let config = Runtime::quic::<64, 2048>()
        .config()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_domains(settings::Domain::fixed::<2>());
    let received = Gate::new();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(config).run(
    (),
dope_test::scope::Run::new(|_, mut session| {
        let endpoint = {
            let mut driver = session.driver();
            Idle(received.clone())
                .bind((Ipv4Addr::LOCALHOST, 0).into(), &mut driver)
                .expect("first endpoint bind failed")
        };
        let result = session
            .with_quiesce(&mut finish, endpoint, Duration::ZERO, |_| {});
        assert!(
            matches!(result, Err(dope_core::executor::session::Error::Quiesce { output: (), drive, disarm: None })
                    if matches!(drive, drive::Error::QuiescenceTimeout))
        );

        let endpoint = {
            let mut driver = session.driver();
            Idle(received.clone())
                .bind((Ipv4Addr::LOCALHOST, 0).into(), &mut driver)
                .expect("forced endpoint must release its only fixed slot")
        };
        assert!(
            session.with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |_| {}).is_ok(),
            "endpoint teardown"
        );
    }), |event| reports.push(event),
    crate::common::scenario::case::checked,
);
    assert!(
        reports.events().expect("reclaim validation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );

    assert_eq!(received.hits(), 0, "idle sockets received a packet");
}
