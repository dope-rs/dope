use {
    common::{
        manifold::datagram::{
            Receive,
            budget::capacity::{Capacity, Stage},
            group, handler,
        },
        scenario,
    },
    dope_core::{
        driver::route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts},
        executor::{Build as _, session::Session},
    },
    dope_manifold::network::datagram::{
        group::Plan,
        plan::{self, Config},
    },
    dope_test::{
        fibers,
        harness::signals::{Gate, Progress as _},
        reclaim::Reports,
    },
    o3::{base::num::Epoch, buffer::storage::NonEmpty},
    std::{cell::Cell, net, num::NonZero, time::Duration},
};

pub mod common;

#[test]
fn charges_complete_slot() {
    const PAYLOAD_BYTES: u32 = 2048;

    let rejected = Gate::new();
    let sent = Gate::new();
    let errors = Cell::new(Vec::new());
    let config = scenario::Runtime::quic::<4096, PAYLOAD_BYTES>().config();
    let bytes = config.receive().buffer_len();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let config = Config::new(1, bytes.into_nonzero().get() as usize - 1, 1)
                .expect("valid send bounds rejected");
            let sender =
                net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("sender bind failed");
            let client = sender.local_addr().expect("sender address");
            let endpoint = {
                let driver = session.driver();
                let plan =
                    Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN).expect("one socket");
                group::Handler::bind(
                    plan,
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    group::State {
                        client,
                        upstream: client,
                        received: Gate::new(),
                        errors: &errors,
                    },
                    group::Case::Budget {
                        rejected: rejected.clone(),
                    },
                    sent.clone(),
                    Gate::new(),
                    driver,
                )
                .expect("endpoint bind failed")
            };
            let addr = endpoint.local_addr(SlotIndex::ZERO).expect("listener");
            assert!(matches!(sender.send_to(&[], addr), Ok(0)));

            let outcome = Session::run_for(session, endpoint, Duration::from_secs(2), |app| {
                let progress = fibers::TEST.try_wait(app, &rejected, 1);
                assert_eq!(errors.take(), []);
                progress.expect("progress wait");
            });
            assert_eq!(errors.take(), []);
            assert!(outcome.is_ok(), "application teardown");
        },
        |native| native.expect("native lifecycle"),
    );
    assert_eq!(sent.hits(), 0);
    assert!(
        reports
            .matches_one(&Receive::<KeyTag<0>>(Parts::new(
                SlotIndex::ZERO,
                Epoch::INITIAL,
            )))
            .expect("reclaim validation")
    );
}

#[test]
fn completion_releases() {
    let errors = Cell::new(Vec::new());
    let receiver =
        net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("receiver bind failed");
    let addr = receiver.local_addr().expect("receiver address unavailable");
    let mut first = Vec::with_capacity(4096);
    first.push(1);
    let mut second = Vec::with_capacity(4096);
    second.push(2);
    let bytes = first.capacity().max(second.capacity());
    assert!(first.len() + second.len() <= bytes);
    assert!(first.capacity() + second.capacity() > bytes);
    let second = NonEmpty::<Vec<u8>>::try_new(second).expect("nonempty second datagram");

    let released = Gate::new();
    let received = Gate::new();
    let config = scenario::Runtime::quic::<4096, 2048>().config();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, session| {
            let config = Config::new(2, bytes, 2).expect("send bounds must be valid");
            let endpoint = {
                let driver = session.driver();
                let plan = plan::Plan::<KeyTag<0>>::new(config)
                    .prepare(driver)
                    .expect("endpoint preparation failed");
                handler::Handler::bind(
                    plan,
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Capacity(Capacity {
                        addr,
                        stage: Stage::Initial(first, second),
                        released: released.clone(),
                        received: received.clone(),
                    }),
                    &errors,
                    driver,
                )
                .expect("endpoint bind failed")
            };

            let outcome = Session::run_for(session, endpoint, Duration::from_secs(2), |app| {
                let progress = fibers::TEST.try_wait(app, &released, 1);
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

    assert_eq!(received.hits(), 0, "send budget fixture received a packet");
}
