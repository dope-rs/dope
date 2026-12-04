use {
    crate::common::{
        Sequence,
        manifold::datagram::{budget::shutdown::*, handler, *},
        scenario,
    },
    dope_core::{
        dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
        driver::route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts},
        executor::{Build as _, drive, session::Session},
    },
    dope_manifold::network::datagram::plan::{self, Config},
    dope_test::{fibers, harness::signals::Gate, reclaim::Reports},
    o3::base::num::Epoch,
    std::{cell::Cell, net, num::NonZero, rc::Rc, time::Duration},
};

pub mod common;

#[test]
fn settles_queue_and_flight() {
    for mode in [Mode::Queue, Mode::Flight] {
        let receiver =
            net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("receiver bind failed");
        let addr = receiver.local_addr().expect("receiver address unavailable");
        let payloads = State::payloads();
        let bytes = payloads.iter().map(Vec::capacity).sum();
        let queued = Gate::new();
        let errors = Cell::new(Vec::new());
        let audit = Rc::new(Sequence::new(
            NonZero::new(usize::from(PENDING)).expect("pending settlement capacity"),
        ));
        let config = scenario::Runtime::quic::<4096, 2048>().config();
        let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

        ().run(
            config,
            (),
            (),
            &mut reports,
            |(), _, session| {
                let config = Config::new(usize::from(PENDING), bytes, 1)
                    .expect("valid send bounds rejected");
                let endpoint = {
                    let driver = session.driver();
                    handler::Handler::bind(
                        plan::Plan::<KeyTag<0>>::new(config)
                            .prepare(driver)
                            .expect("endpoint preparation failed"),
                        (net::Ipv4Addr::LOCALHOST, 0).into(),
                        handler::State::Shutdown(State {
                            addr,
                            payloads: Some(payloads),
                            mode,
                            queued: queued.clone(),
                            audit: Rc::clone(&audit),
                        }),
                        &errors,
                        driver,
                    )
                    .expect("endpoint bind failed")
                };
                let timeout = match mode {
                    Mode::Queue => Duration::from_secs(2),
                    Mode::Flight => Duration::ZERO,
                };
                let result = Session::run_for(session, endpoint, timeout, |app| {
                    let progress = fibers::TEST.try_wait(app, &queued, 1);
                    assert_eq!(errors.take(), []);
                    progress.expect("progress wait");
                });
                assert_eq!(errors.take(), []);
                match mode {
                    Mode::Queue => assert!(result.is_ok(), "application teardown"),
                    Mode::Flight => assert!(
                        matches!(result, Err(dope_core::executor::session::Error::Quiesce {
                            output: (), drive, disarm: None,
                        }) if matches!(drive, drive::Error::QuiescenceTimeout))
                    ),
                }
            },
            |native| native.expect("native lifecycle"),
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
                        Reclaimed::Send { echo, result } => {
                            assert!(
                                send.replace(echo).is_none(),
                                "the in-flight send retires once"
                            );
                            assert_eq!(
                                result.expect("the submitted datagram completed").into_raw(),
                                2
                            );
                        }
                        Reclaimed::Recv { echo, result, flow } => {
                            assert!(
                                recv.replace(echo).is_none(),
                                "the multishot receive retires once"
                            );
                            assert_eq!(*result, Err(dope_core::Errno::CANCELED));
                            assert!(matches!(flow, Flow::Last));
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
        assert!(audit.stopped.get());
        assert_eq!(audit.settled.get(), usize::from(PENDING));
        assert!(
            audit.seen.iter().all(|count| count.get() == 1),
            "every accepted owner must be settled exactly once"
        );
    }
}
