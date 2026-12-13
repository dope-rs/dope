use dope_core::executor::session::PROPAGATE;
use o3::base::num::Epoch;
pub mod common;

use std::{cell::Cell, net, num::NonZero, time::Duration};

use common::{
    manifold::datagram::{Receive, budget, handler},
    scenario::Runtime,
};
use dope_core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope_manifold::{
    ConfigError,
    app::creation,
    network::datagram::{packet, plan, plan::Config},
};
use dope_test::harness::Executor;
use dope_test::{
    harness::signals::{LocalGate, Progress as _},
    reclaim::Reports,
    turn,
};
use o3::{buffer::pool, depot::capacity};

#[test]
fn backlog_recycles() {
    let errors = Cell::new(Vec::new());
    let received = LocalGate::new();
    let received = received.handle();
    let cleared = LocalGate::new();
    let cleared = cleared.handle();
    let config = Runtime::quic::<2, 2048>().config();
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |session, domains, seed| {
            let endpoint = {
                let driver = session.driver();
                handler::Handler::bind(
                    plan::Plan::<KeyTag<0>>::new(Config::new(1, 0, 1).expect("send bounds"))
                        .prepare(driver, common::route(seed), Epoch::INITIAL, domains)
                        .expect("endpoint preparation"),
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Backlog(budget::Backlog {
                        packets: packet::Backlog::try_new(capacity::Count::new(1))
                            .expect("backlog allocation"),
                        received,
                        cleared,
                    }),
                    &errors,
                    driver,
                )
                .expect("endpoint bind")
            };
            let address = endpoint.local_addr();
            let sender = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("sender bind");
            let result = PROPAGATE.run(session, endpoint, Duration::from_secs(2), |app| {
                for byte in 0_u8..3 {
                    assert_eq!(sender.send_to(&[byte], address).expect("datagram"), 1);
                    let progress = turn::TEST.try_wait(app, &received, u32::from(byte) + 1);
                    assert_eq!(errors.take(), []);
                    progress.expect("receive progress");
                }
            });
            assert_eq!(errors.take(), []);
            result.expect("endpoint retirement");
            assert_eq!(cleared.hits(), 1, "shutdown clears an admitted packet");
        })
        .expect("native lifecycle");
    Receive::<KeyTag<0>>::expect_one(&reports);
}

#[test]
fn slots_overflow() {
    Executor((), Runtime::quic::<2, 2048>().config())
        .try_clean(|session, domains, seed| {
            let config = Config::new(1, 0, 1)
                .expect("datagram configuration")
                .retain_slots(NonZero::<usize>::MAX);
            let driver = session.driver();
            let bytes = driver.receive().buffer_len().into_nonzero().get() as usize;
            let result = plan::Plan::<KeyTag<0>>::new(config).prepare::<pool::Cursor>(
                driver,
                common::route(seed),
                Epoch::INITIAL,
                domains,
            );
            assert!(matches!(
                result,
                Err(creation::Error::Config(
                    ConfigError::DatagramReceiveCapacity {
                        slots,
                        bytes: actual,
                    }
                )) if slots == NonZero::<usize>::MAX && actual.get() == bytes
            ));
        })
        .expect("native lifecycle");
}
