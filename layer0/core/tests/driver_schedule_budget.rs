use dope_core::executor::Build as _;
use dope_core::io::{fd::handles::Descriptor, socket::install::Install};
use dope_test::reclaim::Events;
use o3::base::num::Epoch;

use crate::common::driver::support::Drain as _;

pub mod common;

use std::{
    array,
    env::consts,
    net::{Ipv4Addr, UdpSocket},
    num,
    time::Duration,
};

use dope_core::driver::{
    route::{FrameworkTag, KeyTag, Tag, indices::SlotIndex, kind},
    schedule, settings,
};
use dope_test::reclaim::Reports;

use crate::common::rt::profile;

const TWO: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(1);
const FOUR: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(3);
const FULL: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(schedule::LIMIT - 1);
const NEXT: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(schedule::LIMIT);
const OVER: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(schedule::LIMIT + 1);

/// Returns unused resume quota before dispatching queued terminal completions.
#[test]
fn resume_refunds_delivery() {
    use common::{driver::Shutdown, wake::Seen};
    use dope_core::{driver::retained::flight, executor::session};
    use std::cell::Cell;

    const COUNT: usize = 200;
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_queues(settings::QueueLayout::fixed::<256, 256>());
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let peer = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind shutdown peer");
            let address = peer.local_addr().expect("shutdown peer address");
            let socket = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("bind shutdown socket");
            socket.connect(address).expect("connect shutdown socket");
            let driver = core.driver();
            let (socket, _) =
                Install::adopt_udp(&mut *driver, socket.into()).expect("adopt shutdown socket");
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<7>>::new(flight::Capacity::fixed::<
                    COUNT,
                >()))
                .expect("flight fixture")
                .slots();
            let targets = array::from_fn::<_, COUNT, _>(|index| {
                driver
                    .driver_ref()
                    .targets::<KeyTag<7>>()
                    .bind(SlotIndex::from(index as u16), Epoch::INITIAL)
            });
            for target in &targets {
                drop(
                    flights
                        .shutdown(&mut *driver, &socket, *target)
                        .expect("queue terminal shutdown"),
                );
            }
            let mut seen = [false; COUNT];
            let total = Cell::new(0);

            session::Session::run(
                core,
                Shutdown {
                    socket: Descriptor::from(socket),
                    targets,
                    seen: &mut seen,
                    total: &total,
                },
                |app| {
                    let first = app
                        .drive_on(
                            Duration::from_secs(1),
                            Seen {
                                count: &total,
                                expected: COUNT,
                                first: None,
                            },
                        )
                        .expect("terminal shutdown completions");
                    if consts::OS == "macos" {
                        assert_eq!(first, COUNT);
                    }
                },
            )
            .expect("shutdown owner retirement");
            assert_eq!(total.get(), COUNT);
            assert!(seen.into_iter().all(|seen| seen));
        },
        |native| native.expect("native retirement"),
    );
    assert!(
        reports.events().expect("valid reclamation").is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn reserve_is_atomic() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE);

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            {
                let (_, _, turn) = core.split();
                {
                    let active = turn.begin();
                    assert!(matches!(
                        active.turn().app().reserve(OVER, false),
                        schedule::Capacity::Exhausted
                    ));
                    let observed = active.turn().app().reserve(FULL, false);
                    assert!(
                        matches!(&observed, schedule::Capacity::Available(_)),
                        "full batch minus its first item"
                    );
                    if let schedule::Capacity::Available(mut batch) = observed {
                        let work = active.turn().app();
                        assert!(
                            work.permit().is_some(),
                            "only unreserved work remains available"
                        );
                        assert!(
                            work.permit().is_none(),
                            "reserved work cannot be spent through an alias"
                        );
                        // SAFETY: this FULL-item reservation settles exactly TWO items.
                        unsafe { batch.settle(FULL.get() - TWO.get()) };
                        drop(batch);
                        let work = active.turn().app();
                        assert_eq!(work.drain_count(), schedule::LIMIT - 2);
                    }
                }

                {
                    let active = turn.begin();
                    {
                        let observed = active.turn().app().reserve(NEXT, false);
                        assert!(
                            matches!(&observed, schedule::Capacity::Available(_)),
                            "complete budget"
                        );
                        assert!(active.turn().app().permit().is_none());
                    }
                    let work = active.turn().app();
                    assert_eq!(work.drain_count(), schedule::LIMIT);
                }

                {
                    let active = turn.begin();
                    let observed = active.turn().app().reserve(FULL, true);
                    assert!(
                        matches!(&observed, schedule::Capacity::Available(_)),
                        "preceding item and batch capacity"
                    );
                    if let schedule::Capacity::Available(mut batch) = observed {
                        assert_eq!(active.turn().app().drain_count(), 0);
                        // SAFETY: this FULL-item reservation settles exactly TWO items.
                        unsafe { batch.settle(FULL.get() - TWO.get()) };
                        drop(batch);
                        assert_eq!(active.turn().app().drain_count(), schedule::LIMIT - 2);
                    }
                }

                {
                    let active = turn.begin();
                    let observed = active.turn().app().reserve(FULL, true);
                    assert!(
                        matches!(&observed, schedule::Capacity::Available(_)),
                        "replayed batch capacity"
                    );
                    if let schedule::Capacity::Available(batch) = observed {
                        drop(batch);
                        assert_eq!(active.turn().app().drain_count(), schedule::LIMIT - 1);
                    }
                }

                {
                    let active = turn.begin();
                    let observed = active.turn().app().reserve(FOUR, false);
                    assert!(
                        matches!(&observed, schedule::Capacity::Available(_)),
                        "fresh batch capacity"
                    );
                    if let schedule::Capacity::Available(batch) = observed {
                        drop(batch);
                        assert_eq!(active.turn().app().drain_count(), schedule::LIMIT);
                    }
                }
            };
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn maint_share_is_nested() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE);

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let (_, _, turn) = core.split();
            let active = turn.begin();
            let work = active.turn().maint();

            {
                let _share = work.share::<3>();
                assert_eq!(work.remaining(), schedule::LIMIT.div_ceil(3));
                assert!(work.permit().is_some());

                {
                    let _share = work.share::<2>();
                    assert_eq!(
                        work.remaining(),
                        (schedule::LIMIT.div_ceil(3) - 1).div_ceil(2)
                    );
                    assert!(work.permit().is_some());
                }
                assert_eq!(work.remaining(), schedule::LIMIT.div_ceil(3) - 2);
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 2);

            {
                let _share = work.share::<{ usize::MAX }>();
                assert_eq!(work.remaining(), 1);
                assert!(work.permit().is_some());
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 3);

            {
                let _share = work.share::<1>();
                assert_eq!(work.remaining(), schedule::LIMIT - 3);
                assert!(work.permit().is_some());
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 4);
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn app_share_returns_unused() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE);

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let (_, _, turn) = core.split();
            let active = turn.begin();
            let work = active.turn().app();

            {
                let _reserve = work.share::<3>();
                assert_eq!(work.remaining(), schedule::LIMIT.div_ceil(3));
                assert!(work.permit().is_some());
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 1);

            {
                let _reserve = work.share::<2>();
                assert_eq!(work.remaining(), (schedule::LIMIT - 1).div_ceil(2));
                assert!(work.permit().is_some());
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 2);

            {
                let _reserve = work.share::<1>();
                assert_eq!(work.remaining(), schedule::LIMIT - 2);
            }
            assert_eq!(work.remaining(), schedule::LIMIT - 2);
            assert!(!active.is_exhausted());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
