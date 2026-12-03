use o3::base::num::Epoch;
use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{cell::Cell, net, num::NonZero, time::Duration};

use common::{
    manifold::datagram::{Receive, budget, handler},
    scenario::Runtime,
};
use dope_core::driver::route::{
    FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts,
};
use dope_manifold::{
    ConfigError,
    app::creation,
    network::datagram::{packet, plan, plan::Config},
};
use dope_test::{
    fibers,
    harness::signals::{Gate, LocalGate, Progress as _},
    reclaim::{Events, Reports},
};
use o3::{buffer::pool, depot::capacity};

#[test]
fn backlog_recycles() {
    let errors = Cell::new(Vec::new());
    let received = LocalGate::new();
    let received = received.handle();
    let cleared = LocalGate::new();
    let cleared = cleared.handle();
    let runtime = Runtime::quic::<2, 2048>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        runtime.config(),
        (),
        (),
        &mut reports,
        |(), _, session| {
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
                    &errors,
                    &mut driver,
                )
                .expect("endpoint bind")
            };
            let address = endpoint.local_addr();
            let sender = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("sender bind");
            let result = Session::run_for(session, endpoint, Duration::from_secs(2), |app| {
                for byte in 0_u8..3 {
                    assert_eq!(sender.send_to(&[byte], address).expect("datagram"), 1);
                    let progress = fibers::TEST.try_wait(app, &received, u32::from(byte) + 1);
                    assert_eq!(errors.take(), []);
                    progress.expect("receive progress");
                }
            });
            assert_eq!(errors.take(), []);
            result.expect("endpoint retirement");
            assert_eq!(cleared.hits(), 1, "shutdown clears an admitted packet");
        },
        |native| native.expect("native lifecycle"),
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
        let done = Gate::new();
        let errors = Cell::new(Vec::new());
        let runtime = Runtime::quic::<4096, 2048>();
        let bytes = runtime.config().receive().buffer_len();
        let mut reports =
            Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        ().run(
            runtime.config(),
            (),
            (),
            &mut reports,
            |(), _, session| {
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
                        &errors,
                        &mut driver,
                    )
                    .expect("endpoint bind failed")
                };
                let addr = endpoint.local_addr();
                let sender = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0))
                    .expect("sender bind failed");
                assert!(matches!(sender.send_to(&[1], addr), Ok(1)));
                assert!(matches!(sender.send_to(&[2], addr), Ok(1)));

                let outcome = Session::run_for(session, endpoint, Duration::from_secs(2), |app| {
                    let progress = fibers::TEST.try_wait(app, &done, 1);
                    assert_eq!(errors.take(), []);
                    progress.expect("progress wait");
                });
                assert_eq!(errors.take(), []);
                assert!(outcome.is_ok(), "application teardown");
            },
            |native| native.expect("native lifecycle"),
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
    let mut events = Events(Vec::new());
    ().run(
        runtime.config(),
        (),
        (),
        &mut events,
        |(), _, session| {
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
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(events.0.is_empty(), "{:?}", events.0);
}
