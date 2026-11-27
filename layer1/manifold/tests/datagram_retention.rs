pub mod common;

use std::{net, num::NonZero, time::Duration};

use common::{
    manifold::datagram::{Receive, budget, handler},
    scenario::Runtime,
};
use dope_core::driver::route::{
    Epoch, FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts,
};
use dope_manifold::{
    ConfigError,
    app::creation,
    network::datagram::{packet, plan, plan::Config},
};
use dope_core::executor::session::Completion;
use dope_test::{
    fibers,
    harness::signals::{Gate, LocalGate, Progress as _},
    reclaim::Reports,
};
use o3::{buffer::pool, depot::capacity};

#[test]
fn backlog_recycles() {
    let received = LocalGate::new();
    let received = received.handle();
    let cleared = LocalGate::new();
    let cleared = cleared.handle();
    let runtime = Runtime::quic::<2, 2048>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    dope_test::scope::Driver::new(runtime.config()).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let endpoint = {
                let mut driver = session.driver();
                handler::Handler::bind(
                    plan::Plan::<KeyTag<0>>::new(Config::new(1, 0, 1).expect("send bounds"))
                        .prepare(&mut driver)
                        .expect("endpoint preparation"),
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Backlog(budget::Backlog {
                        packets: packet::Backlog::try_new(capacity::Count::new(1))
                            .expect("backlog allocation"),
                        received,
                        cleared,
                    }),
                    &mut driver,
                )
                .expect("endpoint bind")
            };
            let address = endpoint.local_addr();
            let sender = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("sender bind");
            let mut finish = Completion::new();
            session
                .with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |mut app| {
                    for byte in 0_u8..3 {
                        assert_eq!(sender.send_to(&[byte], address).expect("datagram"), 1);
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &received, u32::from(byte) + 1)
                                .expect("receive progress"),
                            fibers::Wait::Reached
                        );
                    }
                })
                .expect("endpoint retirement");
            assert_eq!(cleared.hits(), 1, "shutdown clears an admitted packet");
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(
        reports
            .matches_one(&Receive::<KeyTag<0>>(Parts::new(
                SlotIndex::ZERO,
                Epoch::INITIAL
            )))
            .expect("reclaim validation")
    );
}

#[test]
fn retained_is_bounded() {
    for slots in [false, true] {
        let mut finish = Completion::new();
        let done = Gate::new();
        let runtime = Runtime::quic::<4096, 2048>();
        let bytes = runtime.config().receive().buffer_len();
        let mut reports =
            Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        dope_test::scope::Driver::new(runtime.config()).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let config = Config::new(2, 4096, 2).expect("valid send bounds rejected");
                let config = if slots {
                    config.retain_slots(NonZero::<usize>::MIN)
                } else {
                    config.retain_recv(bytes.into_nonzero().get() as usize)
                };
                let endpoint = {
                    let mut driver = session.driver();
                    let plan = plan::Plan::<KeyTag<0>>::new(config)
                        .prepare(&mut driver)
                        .expect("endpoint preparation failed");

                    handler::Handler::bind(
                        plan,
                        (net::Ipv4Addr::LOCALHOST, 0).into(),
                        handler::State::Retained(budget::Receive {
                            retained: None,
                            capacity: bytes.into_nonzero().get() as usize,
                            done: done.clone(),
                        }),
                        &mut driver,
                    )
                    .expect("endpoint bind failed")
                };
                let addr = endpoint.local_addr();
                let sender = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0))
                    .expect("sender bind failed");
                assert!(matches!(sender.send_to(&[1], addr), Ok(1)));
                assert!(matches!(sender.send_to(&[2], addr), Ok(1)));

                let outcome = session.with_quiesce(
                    &mut finish,
                    endpoint,
                    Duration::from_secs(2),
                    |mut app| {
                        assert_eq!(
                            fibers::TEST
                                .try_wait(&mut app, &done, 1)
                                .expect("progress wait"),
                            fibers::Wait::Reached
                        );
                    },
                );
                assert!(outcome.is_ok(), "application teardown");
            }),
            |event| reports.push(event),
            crate::common::scenario::case::checked,
        );
        assert!(
            reports
                .matches_one(&Receive::<KeyTag<0>>(Parts::new(
                    SlotIndex::ZERO,
                    Epoch::INITIAL,
                )))
                .expect("reclaim validation")
        );
    }
}

#[test]
fn slots_overflow() {
    let runtime = Runtime::quic::<2, 2048>();
    let mut events = Vec::new();
    dope_test::scope::Driver::new(runtime.config()).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let config = Config::new(1, 0, 1)
                .expect("datagram configuration")
                .retain_slots(NonZero::<usize>::MAX);
            let mut driver = session.driver();
            let bytes = driver.receive().buffer_len().into_nonzero().get() as usize;
            let result = plan::Plan::<KeyTag<0>>::new(config).prepare::<pool::Cursor>(&mut driver);
            assert!(matches!(
                result,
                Err(creation::Error::Config(
                    ConfigError::DatagramReceiveCapacity {
                        slots,
                        bytes: actual,
                    }
                )) if slots == NonZero::<usize>::MAX && actual.get() == bytes
            ));
        }),
        |event| events.push(event),
        crate::common::scenario::case::checked,
    );
    assert!(events.is_empty(), "{events:?}");
}
