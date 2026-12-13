use crate::common::{
    manifold::datagram::{
        Receive, budget,
        expected::{Check, Exhaustion, Expected},
        handler::{Handler, State},
    },
    scenario::Runtime,
};
use dope_core::{
    driver::route::{FrameworkTag, KeyTag, Tag, kind},
    executor::session::PROPAGATE,
    io::datagram::{Cause, ReceiveError},
};
use dope_manifold::{
    ConfigError,
    app::creation,
    network::datagram::plan::{Config, Plan},
};
use dope_test::{
    harness::{Executor, signals::Gate},
    reclaim::Reports,
    turn,
};
use o3::{base::num::Epoch, buffer::pool};
use std::{
    cell::Cell,
    net::{Ipv4Addr, UdpSocket},
    num::NonZero,
    time::Duration,
};

#[test]
fn packet_lengths() {
    for packet in [&[][..], &[0xA5]] {
        assert_delivery::<2, 1>(Check::Payload, &[packet]);
    }
    assert_delivery::<2, 8>(Check::Payload, &[b"123456789", b"12345678"]);
}

#[test]
fn retained_packets() {
    assert_delivery::<2, 1>(Check::Recycle, &[&[1], &[2], &[3]]);
    assert_delivery::<4096, 2048>(Check::Budget, &[&[1], &[2]]);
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
            let result = Plan::<KeyTag<0>>::new(config).prepare::<pool::Cursor>(
                driver,
                crate::common::route(seed),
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

fn assert_delivery<const SLOTS: u16, const BYTES: u32>(check: Check, packets: &[&[u8]]) {
    let done = Gate::new();
    let errors = Cell::new(Vec::new());
    let runtime = Runtime::quic::<SLOTS, BYTES>().config();
    let mut reports = Reports::new(runtime, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    Executor((), runtime)
        .try_run(&mut reports, |session, domains, seed| {
            let (config, state) = match check {
                Check::Payload => {
                    let payload = *packets.last().expect("expected packet");
                    assert_eq!(payload.len().max(1), BYTES as usize);
                    let failure =
                        (packets.len() > 1).then_some(ReceiveError::Truncated(Cause::Flags {
                            actual: libc::MSG_TRUNC as u32,
                            payload: BYTES as usize,
                            stored: BYTES as usize,
                        }));
                    (
                        Config::new(1, 0, 1).expect("receive bounds"),
                        State::Expected(Expected {
                            gate: done.clone(),
                            payload,
                            failure,
                        }),
                    )
                }
                Check::Recycle => (
                    Config::new(1, 1, 1)
                        .expect("receive bounds")
                        .retain_slots(NonZero::<usize>::MIN.saturating_add(1)),
                    State::Exhaustion(Exhaustion {
                        retained: None,
                        done: done.clone(),
                    }),
                ),
                Check::Budget => (
                    Config::new(2, 4096, 2)
                        .expect("send bounds")
                        .retain_slots(NonZero::<usize>::MIN),
                    State::Retained(budget::Receive {
                        retained: None,
                        capacity: runtime.receive().buffer_len().into_nonzero().get() as usize,
                        done: done.clone(),
                    }),
                ),
            };
            let driver = session.driver();
            let plan = Plan::<KeyTag<0>>::new(config)
                .prepare(driver, crate::common::route(seed), Epoch::INITIAL, domains)
                .expect("receiver preparation");
            let bind = (Ipv4Addr::LOCALHOST, 0);
            let receiver =
                Handler::bind(plan, bind.into(), state, &errors, driver).expect("receiver bind");
            let addr = receiver.local_addr();
            let sender = UdpSocket::bind(bind).expect("sender bind");
            for bytes in packets {
                assert_eq!(
                    sender.send_to(bytes, addr).expect("send datagram"),
                    bytes.len()
                );
            }
            let outcome = PROPAGATE.run(session, receiver, Duration::from_secs(2), |app| {
                let progress = turn::TEST.try_wait(app, &done, 1);
                assert_eq!(errors.take(), []);
                progress.expect("receive progress");
            });
            assert_eq!(errors.take(), []);
            outcome.expect("application teardown");
        })
        .expect("native lifecycle");
    Receive::<KeyTag<0>>::expect_one(&reports);
}
