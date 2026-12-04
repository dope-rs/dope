use {
    crate::common::{
        manifold::datagram::{handler, owners::*, *},
        scenario,
    },
    dope_core::{
        dope_sys::io::reactor::event::kind::Send,
        driver::{
            retained::flight,
            route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts},
        },
        executor::{Build as _, session::Session},
        io::socket::install::Install,
    },
    dope_manifold::network::datagram::{
        self,
        plan::{self, Config},
        send::Outcome,
    },
    dope_test::{
        fibers,
        harness::signals::{Gate, Progress as _},
        reclaim::Reports,
    },
    o3::base::num::Epoch,
    std::{cell::Cell, net, rc::Rc, time::Duration},
};

pub mod common;

#[test]
fn settles_exact_owner() {
    let addr = net::SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 9));
    let expected = vec![b"send-correlation-owner-1".to_vec(), vec![2; 2000]];
    let source = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("shutdown socket");
    let error = source
        .send_to(&expected[0], addr)
        .err()
        .expect("incompatible native destination");
    let error = dope_core::Errno::try_from(error.raw_os_error().expect("native send error"))
        .expect("errno");
    let settled = Gate::new();
    let received = Gate::new();
    let errors = Cell::new(Vec::new());
    let events = Rc::new(Cell::new(Vec::new()));
    let rejected = Cell::new(None);
    let drops = Cell::new(0);
    let config = scenario::Runtime::quic::<64, 2048>().config();
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    ().run(
        config,
        (),
        (),
        &mut reports,
        |(), _, core| {
            let config = Config::new(1, 4096, 1).expect("single-slot send bounds rejected");
            let endpoint = {
                let driver = core.driver();
                let plan = plan::Plan::<KeyTag<0>>::new(config)
                    .prepare(driver)
                    .expect("IPv4 sender preparation failed");

                handler::Handler::bind(
                    plan,
                    (net::Ipv4Addr::LOCALHOST, 0).into(),
                    handler::State::Failing(FailingSend {
                        addr,
                        pending: expected.clone().into(),
                        active: Owners {
                            queued: None,
                            flight: None,
                        },
                        prior: Owners {
                            queued: None,
                            flight: None,
                        },
                        accepted: None,
                        settled: settled.clone(),
                        received: received.clone(),
                        events: Rc::clone(&events),
                    }),
                    &errors,
                    driver,
                )
                .expect("IPv4 sender bind failed")
            };
            let (socket, flights, retained) = {
                let driver = core.driver();
                let (socket, _) =
                    Install::adopt_udp(driver, source.into()).expect("shutdown descriptor");
                let (flights, retained) = driver
                    .storage()
                    .reborrow()
                    .try_flights(
                        flight::Need::<KeyTag<0, Send>>::new(flight::Capacity::fixed::<1>()).pair(
                            flight::Need::<KeyTag<0, Send>>::new(flight::Capacity::fixed::<1>())
                                .with_tail::<terminal::Backing<'_>>(),
                        ),
                    )
                    .expect("shutdown flights")
                    .split();
                (socket, flights, retained)
            };

            let outcome = Session::run_for(
                core,
                terminal::Observed {
                    endpoint,
                    socket,
                    flights,
                    retained,
                    stage: terminal::Stage::Prepare {
                        addr,
                        drops: &drops,
                    },
                    settled: &settled,
                    held: None,
                    rejected: &rejected,
                },
                Duration::from_secs(2),
                |app| {
                    let progress = fibers::TEST.try_wait(app, &settled, 3);
                    assert_eq!(errors.take(), []);
                    assert_eq!(
                        rejected.get(),
                        Some(Ok(true)),
                        "native completion rejection"
                    );
                    progress.expect("progress wait");
                },
            );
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

    assert_eq!(drops.get(), 1, "typed backing is destroyed once");
    let events = events.take();
    assert_eq!(received.hits(), 0, "send failure fixture received a packet");
    assert_eq!(events.len(), expected.len());
    for (index, (event, expected)) in events.iter().zip(&expected).enumerate() {
        assert_eq!(event.addr, addr);
        assert_eq!(event.payload.as_ref(), expected.as_slice());
        let errno = match (&event.outcome, index == 1 && datagram::GSO_LIMITS.is_some()) {
            (Outcome::Failed(errno), false) | (Outcome::GsoFailed(errno), true) => *errno,
            _ => panic!("native send failure"),
        };
        assert_eq!(errno, error);
    }
}
