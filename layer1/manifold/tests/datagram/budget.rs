use dope_test::harness::Executor;
use {
    crate::common::{
        manifold::datagram::{
            Receive,
            budget::capacity::{Capacity, Stage},
            group, handler,
        },
        scenario,
    },
    dope_core::{
        driver::route::{FrameworkTag, KeyTag, Tag, kind},
        executor::session::PROPAGATE,
    },
    dope_manifold::network::datagram::{
        group::Plan,
        plan::{self, Config},
    },
    dope_test::{
        harness::signals::{Gate, Progress as _},
        reclaim::Reports,
        turn,
    },
    o3::buffer::storage::NonEmpty,
    std::{cell::Cell, net, num::NonZero, time::Duration},
};

use o3::base::num::Epoch;
#[test]
fn charges_complete_slot() {
    const PAYLOAD_BYTES: u32 = 2048;

    let state = group::State::default();
    let config = scenario::Runtime::quic::<4096, PAYLOAD_BYTES>().config();
    let bytes = config.receive().buffer_len();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    Executor((), config)
        .try_run(&mut reports, |session, domains, seed| {
            let config = Config::new(1, bytes.into_nonzero().get() as usize - 1, 1)
                .expect("valid send bounds rejected");
            let sender =
                net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("sender bind failed");
            let plan = Plan::<KeyTag<0>>::try_new(config, NonZero::<u32>::MIN).expect("one socket");
            let (endpoint, addr) = state
                .bind(
                    plan,
                    group::Case::Budget,
                    session.driver(),
                    crate::common::route(seed),
                    domains,
                )
                .expect("endpoint bind failed");
            assert!(matches!(sender.send_to(&[], addr), Ok(0)));

            let outcome = PROPAGATE.run(session, endpoint, Duration::from_secs(2), |app| {
                let progress = turn::TEST.try_wait(app, &state.received.handle(), 1);
                assert_eq!(state.errors.take(), []);
                progress.expect("progress wait");
            });
            assert_eq!(state.errors.take(), []);
            assert!(outcome.is_ok(), "application teardown");
        })
        .expect("native lifecycle");
    assert_eq!(state.sent.handle().hits(), 0);
    Receive::<KeyTag<0>>::expect_one(&reports);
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

    Executor((), config)
        .try_run(&mut reports, |session, domains, seed| {
            let config = Config::new(2, bytes, 2).expect("send bounds must be valid");
            let endpoint = {
                let driver = session.driver();
                let plan = plan::Plan::<KeyTag<0>>::new(config)
                    .prepare(driver, crate::common::route(seed), Epoch::INITIAL, domains)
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

            let outcome = PROPAGATE.run(session, endpoint, Duration::from_secs(2), |app| {
                let progress = turn::TEST.try_wait(app, &released, 1);
                assert_eq!(errors.take(), []);
                progress.expect("progress wait");
            });
            assert_eq!(errors.take(), []);
            assert!(outcome.is_ok(), "application teardown");
        })
        .expect("native lifecycle");
    Receive::<KeyTag<0>>::expect_one(&reports);

    assert_eq!(received.hits(), 0, "send budget fixture received a packet");
}

#[test]
fn returns_allocation() {
    use crate::common::manifold::datagram::senders::App;
    use dope_core::driver::settings::claim::Needs;
    use dope_test::harness::signals::LocalGate;
    use o3::{
        base::Either::{Left, Right},
        buffer::{bytes::bounded, write::Sink as _},
    };

    let mut storage = Vec::with_capacity(64);
    storage.extend_from_slice(b"pseudo-prefix");
    let pointer = storage.as_ptr();
    let bytes = storage.capacity();
    let start = storage.len();
    storage.push(b'r');
    let mut suffix = bounded::Suffix::try_new(storage, start).expect("suffix");
    suffix.append().write_slice(b"etry-wire").expect("wire");
    let mut tail = suffix.append();
    tail.write_slice(b"discard").expect("discard");
    tail.rollback();

    let local = net::SocketAddr::from((net::Ipv4Addr::LOCALHOST, 0));
    let receiver = net::UdpSocket::bind(local).expect("receiver");
    receiver
        .set_read_timeout(Some(Duration::from_secs(1)))
        .expect("receive timeout");
    let plan = plan::Plan::<KeyTag<0>>::new(Config::new(1, bytes, 1).expect("send bounds"));
    let config = Needs::new()
        .include(plan.claim())
        .expect("claim")
        .apply_to(scenario::Runtime::quic::<16, 2048>().config())
        .expect("driver config");
    let mut reports = Reports::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let settled = LocalGate::new();
    let returned = Cell::new(None);
    let error = Cell::new(None);
    Executor((), config)
        .try_run(&mut reports, |core, domains, seed| {
            let driver = core.driver();
            let socket = plan
                .prepare(driver, crate::common::route(seed), Epoch::INITIAL, domains)
                .expect("prepare")
                .bind::<false>(local, driver)
                .expect("bind");
            let sender = App {
                socket,
                pending: Some(Left(Right(suffix))),
                returned: &returned,
                error: &error,
                address: receiver.local_addr().expect("address"),
                gate: settled.handle(),
            };
            PROPAGATE
                .run(core, sender, Duration::from_secs(2), |app| {
                    turn::TEST
                        .try_wait(app, &settled.handle(), 1)
                        .expect("settlement");
                })
                .expect("application teardown");
        })
        .expect("native lifecycle");
    Receive::<KeyTag<0>>::expect_one(&reports);
    assert_eq!(error.take(), None);
    let mut received = [0; 64];
    let (len, _) = receiver.recv_from(&mut received).expect("receive suffix");
    assert_eq!(&received[..len], b"retry-wire");
    let Some(Left(Right(suffix))) = returned.take() else {
        panic!("missing suffix");
    };
    let storage = suffix.into_storage();
    assert_eq!(storage.as_ptr(), pointer);
    assert_eq!(storage.capacity(), bytes);
    assert_eq!(storage, b"pseudo-prefixretry-wire");
}
