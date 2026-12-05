use dope_core::executor::Build as _;
use dope_core::{driver::life::creation, executor::session::Session};
use o3::base::num::Epoch;
use std::convert::Infallible;
pub mod common;

use std::{
    cell::Cell,
    net::{Ipv4Addr, UdpSocket},
    time::Duration,
};

use dope_core::{
    driver::route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts},
    io::datagram::{Cause, ReceiveError},
};
use dope_manifold::network::datagram::plan::{Config, Plan};
use dope_test::harness::Executor;
use dope_test::{fibers, harness::signals::Gate, reclaim::Reports};

use crate::common::{
    manifold::datagram::{expected::*, handler, *},
    scenario::Runtime,
};

#[test]
fn empty_is_packet() {
    assert_packet::<1>(&[], None, |native| native.expect("native lifecycle"));
}

#[test]
fn byte_fits_slot() {
    assert_packet::<1>(&[0xA5], None, |native| native.expect("native lifecycle"));
}

#[test]
fn truncation_resumes() {
    assert_packet::<8>(b"12345678", Some(b"123456789"), |native| {
        native.expect("native lifecycle")
    });
}

#[test]
fn packet_return_resumes() {
    let done = Gate::new();
    let errors = Cell::new(Vec::new());
    let runtime = Runtime::quic::<2, 1>();
    let bytes = runtime.config().receive().buffer_len();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    Executor((), runtime.config()).run(
        &mut reports,
        |session| {
            let config = Config::new(1, 1, 1).expect("valid datagram bounds rejected");
            let config = config.retain_recv(2 * bytes.into_nonzero().get() as usize);
            let receiver = {
                let mut driver = session.driver();
                let plan = Plan::<KeyTag<0>>::new(config)
                    .prepare(&mut driver)
                    .expect("receiver preparation failed");
                handler::Handler::bind(
                    plan,
                    (Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Exhaustion(Exhaustion {
                        retained: None,
                        done: done.clone(),
                    }),
                    &errors,
                    &mut driver,
                )
                .expect("receiver bind failed")
            };
            let addr = receiver.local_addr();
            let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("sender bind failed");
            for payload in [1, 2, 3] {
                assert!(matches!(sender.send_to(&[payload], addr), Ok(1)));
            }

            let outcome = Session::run_for(session, receiver, Duration::from_secs(2), |app| {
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

fn assert_packet<const BYTES: u32>(
    payload: &'static [u8],
    excess: Option<&[u8]>,
    finish: impl for<'error> FnOnce(Result<(), creation::Cause<'error, &'error Infallible>>),
) {
    assert_eq!(payload.len().max(1), BYTES as usize);
    let gate = Gate::new();
    let errors = Cell::new(Vec::new());
    let runtime = Runtime::quic::<2, BYTES>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        runtime.config(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let config = Config::new(1, 0, 1).expect("receive-only bounds rejected");
            let receiver = {
                let mut driver = session.driver();
                let plan = Plan::<KeyTag<0>>::new(config)
                    .prepare(&mut driver)
                    .expect("receiver preparation failed");
                handler::Handler::bind(
                    plan,
                    (Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Expected(Expected {
                        gate: gate.clone(),
                        payload,
                        failure: excess.map(|_| {
                            ReceiveError::Truncated(Cause::Flags {
                                actual: libc::MSG_TRUNC as u32,
                                payload: BYTES as usize,
                                stored: BYTES as usize,
                            })
                        }),
                    }),
                    &errors,
                    &mut driver,
                )
                .expect("receiver bind failed")
            };
            let addr = receiver.local_addr();
            let sender = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("sender bind failed");
            if let Some(bytes) = excess {
                assert!(matches!(sender.send_to(bytes, addr), Ok(len) if len == bytes.len()));
            }
            assert!(matches!(sender.send_to(payload, addr), Ok(len) if len == payload.len()));

            let outcome = Session::run_for(session, receiver, Duration::from_secs(2), |app| {
                let progress = fibers::TEST.try_wait(app, &gate, 1);
                assert_eq!(errors.take(), []);
                progress.expect("progress wait");
            });
            assert_eq!(errors.take(), []);
            assert!(outcome.is_ok(), "application teardown");
        },
        finish,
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
