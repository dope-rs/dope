pub mod common;

use std::{cell::Cell, net, num::NonZero, rc::Rc, time::Duration};

use dope_core::{
    driver::route::{Epoch, FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts},
    io,
};
use dope_manifold::network::datagram::{plan, plan::Config};
use dope_core::executor::{drive, session::Completion};
use dope_test::{fibers, harness::signals::Gate, reclaim::Reports};

use crate::common::{
    Sequence,
    manifold::datagram::{budget::shutdown::*, handler, *},
    scenario::Runtime,
};

#[test]
fn settles_queued_and_forced_owners() {
    for mode in [Mode::Queue, Mode::Flight] {
        let mut finish = Completion::new();
        let receiver =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("receiver bind failed");
        let addr = receiver.local_addr().expect("receiver address unavailable");
        let payloads = State::payloads();
        let bytes = payloads.iter().map(Vec::capacity).sum();
        let queued = Gate::new();
        let owned = Cell::new(true);
        let audit = Rc::new(Sequence::new(
            NonZero::new(usize::from(PENDING)).expect("pending settlement capacity"),
        ));
        let runtime = Runtime::quic::<4096, 2048>();
        let mut reports =
            Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        dope_test::scope::Driver::new(runtime.config()).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let config = Config::new(usize::from(PENDING), bytes, 1)
                    .expect("valid send bounds rejected");
                let endpoint = {
                    let mut driver = session.driver();
                    handler::Handler::bind(
                        plan::Plan::<KeyTag<0>>::new(config)
                            .prepare(&mut driver)
                            .expect("endpoint preparation failed"),
                        (net::Ipv4Addr::LOCALHOST, 0).into(),
                        handler::State::Shutdown(State {
                            addr,
                            payloads: Some(payloads),
                            mode,
                            queued: queued.clone(),
                            audit: Rc::clone(&audit),
                            owned: &owned,
                        }),
                        &mut driver,
                    )
                    .expect("endpoint bind failed")
                };
                let timeout = match mode {
                    Mode::Queue => Duration::from_secs(2),
                    Mode::Flight => Duration::ZERO,
                };
                let result = session.with_quiesce(&mut finish, endpoint, timeout, |mut app| {
                    assert_eq!(
                        fibers::TEST
                            .try_wait(&mut app, &queued, 1)
                            .expect("progress wait"),
                        fibers::Wait::Reached
                    );
                });
                match mode {
                    Mode::Queue => assert!(result.is_ok(), "application teardown"),
                    Mode::Flight => assert!(
                        matches!(result, Err(dope_core::executor::session::Error::Quiesce {
                            output: (), drive, disarm: None,
                        }) if matches!(drive, drive::Error::QuiescenceTimeout))
                    ),
                }
            }),
            |event| reports.push(event),
            crate::common::scenario::case::checked,
        );
        match mode {
            Mode::Queue => assert!(
                reports
                    .matches_one(&Receive::<KeyTag<0>>(Parts::new(
                        SlotIndex::ZERO,
                        Epoch::INITIAL,
                    )))
                    .expect("reclaim validation")
            ),
            Mode::Flight => {
                let events = reports.events().expect("reclaim validation");
                assert_eq!(events.len(), 2, "one send and one receive remain native");
                let mut send = None;
                let mut recv = None;
                for event in events {
                    match event {
                        io::Reclaimed::Send { echo, result } => {
                            assert!(
                                send.replace(echo).is_none(),
                                "the in-flight send retires once"
                            );
                            assert_eq!(
                                result.expect("the submitted datagram completed").into_raw(),
                                2
                            );
                        }
                        io::Reclaimed::Recv { echo, result, flow } => {
                            assert!(
                                recv.replace(echo).is_none(),
                                "the multishot receive retires once"
                            );
                            assert_eq!(*result, Err(dope_core::Errno::CANCELED));
                            assert!(matches!(flow, dope_core::io::event::batch::Flow::Last));
                        }
                        event => panic!("unexpected reclaimed operation: {event:?}"),
                    }
                }
                assert_ne!(
                    send, recv,
                    "send and receive retain distinct flight identities"
                );
                assert!(
                    audit.forced.get(),
                    "the single in-flight FIFO owner must retire after every queued owner"
                );
            }
        }
        assert_eq!(
            audit.received.get(),
            0,
            "shutdown fixture received a packet"
        );
        assert!(owned.get(), "shutdown settlements preserve owned payloads");
        assert!(audit.stopped.get());
        assert_eq!(audit.settled.get(), usize::from(PENDING));
        assert!(
            audit.seen.iter().all(|count| count.get() == 1),
            "every accepted owner must be settled exactly once"
        );
    }
}
