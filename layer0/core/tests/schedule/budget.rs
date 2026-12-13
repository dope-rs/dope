use dope_core::executor::root::Runner as _;
use dope_core::io::{fd::handles::Descriptor, socket::install::Install};
use dope_test::harness::Executor;

use dope_test::setup::{profile, support::Targets as _};

use std::{array, net::UdpSocket, num, time::Duration};

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule, settings,
};

const FOUR: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(3);
const FULL: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(schedule::LIMIT - 1);
const NEXT: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(schedule::LIMIT);
const OVER: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(schedule::LIMIT + 1);

/// Returns unused resume quota before dispatching queued terminal completions.
#[test]
fn resume_refunds_delivery() {
    use crate::common::{
        driver::{Native as _, SYNC_CLOSE, Shutdown},
        wake::Seen,
    };
    use dope_core::executor::session;
    use std::cell::Cell;

    const COUNT: usize = 200;
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_queues(settings::QueueLayout::fixed::<256, 256>());
    Executor::audit(
        config,
        [crate::common::FRAMEWORK],
        |core, group: &mut crate::common::Udp, _| {
            let peer = UdpSocket::bind(crate::common::LOCALHOST).expect("bind shutdown peer");
            let address = peer.local_addr().expect("shutdown peer address");
            let (socket, lease) = group.try_bind().expect("UDP group");
            socket.connect(address).expect("connect shutdown socket");
            let driver = core.driver();
            let (socket, _) = Install::adopt_routed(driver, lease).expect("adopt shutdown socket");
            let socket = Descriptor::from(socket);
            let flights = driver
                .try_slots::<KeyTag<7>, COUNT>()
                .expect("flight fixture");
            let site = driver.driver_ref();
            let targets = array::from_fn::<_, COUNT, _>(|index| {
                site.tuned_target::<KeyTag<7>>(SlotIndex::from(index as u16))
            });
            for target in &targets {
                drop(
                    flights
                        .shutdown(driver, &socket, *target)
                        .expect("queue terminal shutdown"),
                );
            }
            let seen = [const { Cell::new(false) }; COUNT];
            let total = Cell::new(0);

            session::PROPAGATE
                .run(
                    core,
                    Shutdown {
                        socket,
                        targets,
                        seen: &seen,
                        total: &total,
                    },
                    (),
                    |app| {
                        let first = app
                            .run_turns(Duration::from_secs(1), Seen::new(&total, COUNT))
                            .expect("terminal shutdown completions");
                        if SYNC_CLOSE {
                            assert_eq!(first, COUNT);
                        }
                    },
                )
                .expect("shutdown owner retirement");
            assert_eq!(total.get(), COUNT);
            assert!(seen.into_iter().all(Cell::into_inner));
        },
    );
}

#[test]
fn quota_refund() {
    use schedule::Capacity::{Available, Exhausted};

    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, _, turn) = core.split();
            for (size, debit, limit, spent) in [
                (FULL, false, true, 2),
                (NEXT, false, false, 0),
                (FULL, true, true, 2),
                (FULL, true, false, 1),
                (FOUR, false, false, 0),
            ] {
                let active = turn.begin();
                let work = active.turn().app();
                if limit && !debit {
                    assert!(matches!(work.reserve(OVER, false), Exhausted));
                }
                let Available(mut batch) = work.reserve(size, debit) else {
                    unreachable!("reservation")
                };
                let alias = active.turn().app();
                if limit && !debit {
                    assert!(alias.permit().is_some());
                }
                if limit || size == NEXT {
                    assert!(alias.permit().is_none());
                }
                if limit {
                    batch.limit(schedule::LIMIT - 2);
                }
                drop(batch);
                assert_eq!(work.remaining(), schedule::LIMIT - spent);
            }

            let active = turn.begin();
            let app = active.turn().app();
            let maint = active.turn().maint();
            let third = schedule::LIMIT.div_ceil(3);
            let outer = maint.share::<3>();
            let first = app.share::<3>();
            assert_eq!((app.remaining(), maint.remaining()), (third, third));
            assert!(app.permit().is_some());
            assert!(maint.permit().is_some());
            drop(first);
            assert_eq!(app.remaining(), schedule::LIMIT - 1);

            let half = app.share::<2>();
            let inner = maint.share::<2>();
            assert_eq!(app.remaining(), (schedule::LIMIT - 1).div_ceil(2));
            assert_eq!(maint.remaining(), (third - 1).div_ceil(2));
            assert!(app.permit().is_some());
            assert!(maint.permit().is_some());
            drop((half, inner));
            assert_eq!(app.remaining(), schedule::LIMIT - 2);
            assert_eq!(maint.remaining(), third - 2);
            drop(outer);
            assert_eq!(maint.remaining(), schedule::LIMIT - 2);

            let last = maint.share::<{ usize::MAX }>();
            assert_eq!(maint.remaining(), 1);
            assert!(maint.permit().is_some());
            drop(last);
            assert_eq!(maint.remaining(), schedule::LIMIT - 3);

            let full = (app.share::<1>(), maint.share::<1>());
            assert_eq!(app.remaining(), schedule::LIMIT - 2);
            assert_eq!(maint.remaining(), schedule::LIMIT - 3);
            assert!(maint.permit().is_some());
            drop(full);
            assert_eq!(app.remaining(), schedule::LIMIT - 2);
            assert_eq!(maint.remaining(), schedule::LIMIT - 4);
            assert!(!active.is_exhausted());
        })
        .expect("native retirement");
}
