pub mod common;

use std::{net, time::Duration};

use common::{
    manifold::datagram::{
        Receive,
        budget::{Packet, capacity::Capacity},
        handler,
    },
    scenario::Runtime,
};
use dope_core::driver::route::{
    Epoch, FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts,
};
use dope_manifold::network::datagram::{plan, plan::Config};
use dope_core::executor::session::Completion;
use dope_test::{
    fibers,
    harness::signals::{Gate, Progress as _},
    reclaim::Reports,
};
use o3::buffer::storage::NonEmpty;

#[test]
fn charges_complete_slot() {
    let mut finish = Completion::new();
    const PAYLOAD_BYTES: u32 = 2048;

    let rejected = Gate::new();
    let runtime = Runtime::quic::<4096, PAYLOAD_BYTES>();
    let bytes = runtime.config().receive().buffer_len();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(runtime.config()).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let config = Config::new(1, bytes.into_nonzero().get() as usize - 1, 1)
                .expect("valid send bounds rejected");
            let endpoint = {
                let mut driver = session.driver();
                let plan = plan::Plan::<KeyTag<0>>::new(config)
                    .prepare(&mut driver)
                    .expect("endpoint preparation failed");
                handler::Handler::bind(
                    plan,
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Packet(Packet {
                        rejected: rejected.clone(),
                    }),
                    &mut driver,
                )
                .expect("endpoint bind failed")
            };
            let addr = endpoint.local_addr();
            let sender =
                net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("sender bind failed");
            assert!(matches!(sender.send_to(&[], addr), Ok(0)));

            let outcome =
                session.with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |mut app| {
                    assert_eq!(
                        fibers::TEST
                            .try_wait(&mut app, &rejected, 1)
                            .expect("progress wait"),
                        fibers::Wait::Reached
                    );
                });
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

#[test]
fn completion_releases() {
    let mut finish = Completion::new();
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
    let runtime = Runtime::quic::<4096, 2048>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(runtime.config()).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let config = Config::new(2, bytes, 2).expect("send bounds must be valid");
            let endpoint = {
                let mut driver = session.driver();
                let plan = plan::Plan::<KeyTag<0>>::new(config)
                    .prepare(&mut driver)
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
                    &mut driver,
                )
                .expect("endpoint bind failed")
            };

            let outcome =
                session.with_quiesce(&mut finish, endpoint, Duration::from_secs(2), |mut app| {
                    assert_eq!(
                        fibers::TEST
                            .try_wait(&mut app, &released, 1)
                            .expect("progress wait"),
                        fibers::Wait::Reached
                    );
                });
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

    assert_eq!(received.hits(), 0, "send budget fixture received a packet");
}
