pub mod common;

use std::{cell::Cell, net, rc::Rc, time::Duration};

use dope_core::{
    driver::{
        retained::flight,
        route::{Epoch, FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table::Parts},
    },
    io::socket::install::Install,
};
use dope_manifold::network::{
    datagram,
    datagram::{plan, plan::Config, send::Outcome},
};
use dope_core::executor::session::Completion;
use dope_test::{
    fibers,
    harness::signals::{Gate, Progress as _},
    reclaim::Reports,
};

use crate::common::{
    manifold::datagram::{handler, owners::*, *},
    scenario::Runtime,
};

#[test]
fn settles_exact_owner() {
    let mut finish = Completion::new();
    let addr = net::SocketAddr::from(([0, 0, 0, 0, 0, 0, 0, 1], 9));
    let expected = vec![b"send-correlation-owner-1".to_vec(), vec![2; 2000]];
    let source = net::UdpSocket::bind((net::Ipv4Addr::LOCALHOST, 0)).expect("shutdown socket");
    let error = source
        .send_to(&expected[0], addr)
        .expect_err("incompatible native destination");
    let error = dope_core::Errno::try_from(error.raw_os_error().expect("native send error"))
        .expect("errno");
    let settled = Gate::new();
    let received = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let rejected = Cell::new(None);
    let drops = Cell::new(0);
    let runtime = Runtime::quic::<64, 2048>();
    let mut reports =
        Reports::<_>::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    dope_test::scope::Driver::new(runtime.config()).run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let config = Config::new(1, 4096, 1).expect("single-slot send bounds rejected");
            let endpoint = {
                let mut driver = session.driver();
                let plan = plan::Plan::<KeyTag<0>>::new(config)
                    .prepare(&mut driver)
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
                    &mut driver,
                )
                .expect("IPv4 sender bind failed")
            };
            let (socket, flights, retained) = {
                let mut driver = session.driver();
                let (socket, _) = Install::adopt_udp(driver.reborrow(), source.into())
                    .expect("shutdown descriptor");
                let (flights, retained) = driver
                    .storage
                    .reborrow()
                    .try_flights(
                        flight::Need::<KeyTag<0>>::new(flight::Capacity::fixed::<1>()).pair(
                            flight::Need::<KeyTag<0>>::new(flight::Capacity::fixed::<1>())
                                .with_tail::<completion::Backing<'_>>(),
                        ),
                    )
                    .expect("shutdown flights")
                    .retained_pair();
                (socket, flights, retained)
            };

            let outcome = session.with_quiesce(
                &mut finish,
                completion::Observed {
                    endpoint,
                    socket,
                    flights,
                    retained,
                    addr,
                    drops: &drops,
                    settled: &settled,
                    held: None,
                    shutdown: None,
                    completed: None,
                    rejected: &rejected,
                },
                Duration::from_secs(2),
                |mut app| {
                    assert_eq!(
                        fibers::TEST
                            .try_wait(&mut app, &settled, 3)
                            .expect("progress wait"),
                        fibers::Wait::Reached
                    );
                },
            );
            assert!(outcome.is_ok(), "application teardown");
        }),
        |event| reports.push(event),
        crate::common::scenario::case::checked,
    );
    assert_eq!(
        rejected.get(),
        Some(true),
        "unrelated native send was accepted"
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
        assert_eq!(
            event.payload.as_ref().map(|payload| payload.as_ref()),
            Some(expected.as_slice())
        );
        let errno = match (&event.outcome, index == 1 && datagram::GSO_LIMITS.is_some()) {
            (Outcome::Failed(errno), false) | (Outcome::GsoFailed(errno), true) => *errno,
            _ => panic!("native send failure"),
        };
        assert_eq!(errno, error);
    }
}
