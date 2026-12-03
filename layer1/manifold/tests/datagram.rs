use o3::base::num::Epoch;
use dope_core::executor::{Build as _, session::Session};
pub mod common;

use std::{cell::Cell, net, num::NonZero, time::Duration};

use common::{
    manifold::datagram::{
        Receive, group,
        handler::{self, Busy},
    },
    scenario::Runtime,
};
use dope_core::driver::route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind, table};
use dope_manifold::{
    ConfigError,
    network::datagram::plan::{Config, Plan},
};
use dope_test::{
    alloc::Tracker,
    harness::{
        peer::udp,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn send_bounds_progress() {
    assert!(matches!(
        Config::new(0, 1, 1),
        Err(ConfigError::DatagramPendingZero)
    ));
    let route = table::Capacity::try_from(usize::MAX).err();
    assert!(
        matches!(Config::new(usize::MAX, 1, 1), Err(ConfigError::DatagramPendingCapacity(error)) if Some(error) == route)
    );
    assert!(matches!(
        Config::new(1, 1, 0),
        Err(ConfigError::DatagramFlightZero)
    ));
    assert!(
        matches!(Config::new(1, 1, usize::MAX), Err(ConfigError::DatagramFlightCapacity(error)) if Some(error) == route)
    );

    assert!(Config::new(2, 3, 4).is_ok());
}

#[test]
fn shares_one_credit() {
    let errors = Cell::new(Vec::new());
    let peer = udp::Socket::bind((net::Ipv4Addr::LOCALHOST, 0).into()).expect("peer socket");
    peer.nonblock(true);
    let handled = Gate::new();
    let received = Gate::new();
    let settled = Gate::new();
    let rejected = Gate::new();
    let runtime = Runtime::quic::<64, 2048>();
    let mut reports = Reports::new(runtime.config(), [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        runtime.config(),
        (),
        (),
        &mut reports,
        |(), _, scope| {
            let config = Config::new(1, 3, 1).expect("single send slot");
            let mut driver = scope.driver();
            let endpoint = handler::Handler::bind(
                Plan::<KeyTag<0>>::new(config)
                    .prepare(&mut driver)
                    .expect("endpoint preparation"),
                (net::Ipv4Addr::LOCALHOST, 0).into(),
                handler::State::Busy(Busy {
                    addr: peer.local_addr().expect("peer address"),
                    pending: [1, 2, 3].map(|byte| vec![byte]),
                    next: 0,
                    handled: handled.clone(),
                    received: received.clone(),
                    settled: settled.clone(),
                    rejected: rejected.clone(),
                }),
                &errors,
                &mut driver,
            )
            .expect("endpoint bind");
            let address = endpoint.local_addr();
            assert_eq!(peer.send_to(&[9], address).expect("initial packet"), 1);
            let result = Session::run_for(scope, endpoint, Duration::from_secs(2), |app| {
                let ((), allocs) = Tracker::usage(|| {
                    let mut bytes = [0; 2];
                    for expected in [1, 2, 3] {
                        let result = app.drive_on(
                            Duration::from_secs(2),
                            group::Read {
                                socket: &peer,
                                bytes: &mut bytes,
                                credits: NonZero::<usize>::MIN,
                            },
                        );
                        assert_eq!(errors.take(), []);
                        let (length, source, left) = result
                            .expect("progress under one credit")
                            .expect("native datagram");
                        assert_eq!(
                            (&bytes[..length], source, left),
                            (&[expected][..], address, 1)
                        );
                    }
                });
                assert_eq!(allocs, (0, 0), "packet path reuses owned storage");
                assert_eq!(received.hits(), 1);
                assert!(settled.hits() >= 2);
                assert!(handled.hits() >= 3);
                assert!(rejected.hits() >= 1, "producer retried the full queue");
            });
            assert_eq!(errors.take(), []);
            assert!(result.is_ok(), "endpoint quiescence");
        },
        |native| native.expect("native lifecycle"),
    );
    assert_eq!(settled.hits(), 3);
    assert!(
        reports
            .matches_one(&Receive::<KeyTag<0>>(table::Parts::new(
                SlotIndex::ZERO,
                Epoch::INITIAL,
            )))
            .expect("reclaim validation")
    );
}
