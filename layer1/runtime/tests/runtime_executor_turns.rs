pub mod common;

use std::{array, cell::Cell, net::UdpSocket, ops::ControlFlow, time::Duration};

use dope_core::{
    dope_sys::io::reactor::{complete::flags::Flow, event::Reclaimed},
    driver::{
        retained::flight,
        route::{self, KeyTag, indices::SlotIndex},
        schedule::{self, clock::Deadline},
        settings::{self, Config, demands::slots::Slots},
    },
    executor::session::PROPAGATE,
    io::{
        fd::handles::Descriptor,
        socket::{self, install::Install},
    },
};
use dope_runtime::shutdown;
use dope_test::{
    harness::{Executor, observe::Trace, scenario::TIMEOUT},
    reclaim::Reports,
    setup::support::Targets as _,
    turn::Harness,
};

use crate::common::{
    runtime::executor::turns::*,
    scenario::rt::{QUIC, Shutdown},
};

#[test]
fn bounds_ready_cascade() {
    cascade::<1, 4>(QUIC, 2, 4);
    let config = QUIC.set_schedule(settings::Schedule::new(
        Slots::fixed::<300>(),
        QUIC.schedule().timers(),
    ));
    cascade::<300, 0>(config, 256, 300);
}

fn cascade<const N: usize, const STOP: usize>(config: Config, expected: usize, total: usize) {
    let polls = Cell::new(Some(0));
    let first = Cell::new(None);
    Executor::try_stopped(config)
        .expect("shutdown")
        .try_clean(|session, _: &mut (), _| {
            let driver = session.driver_ref();
            let target = driver.tuned_target(SlotIndex::ZERO).dispatch();
            let ready = array::from_fn(|_| driver.ready().make_slot(target).expect("ready slot"));
            for slot in &ready {
                slot.activate();
            }
            let owner = Cascade::<N, STOP> {
                ready,
                polls: &polls,
                first: &first,
            };
            PROPAGATE
                .run(session, owner, TIMEOUT, |app| app.run(()).map(|_| ()))
                .expect("application teardown")
                .expect("application drive");
        })
        .expect("executor completion");
    assert_eq!(first.get(), Some(expected));
    assert_eq!(polls.get(), Some(total));
}

#[test]
fn admits_root_and_park() {
    let active = Cell::new(None);
    let parked = Cell::new(None);
    Executor::try_stopped(QUIC)
        .expect("shutdown")
        .try_clean(|session, _: &mut (), _| {
            let driver = session.driver_ref();
            let target = driver.tuned_target(SlotIndex::ZERO).dispatch();
            let ready = driver.ready().make_slot(target).expect("ready slot");
            ready.activate();
            let owner = Saturate {
                ready,
                activated: &active,
                parked: &parked,
            };
            PROPAGATE
                .run(session, owner, TIMEOUT, |app| {
                    assert!(matches!(
                        app.drive_until((), Admitted),
                        Ok(ControlFlow::Break(true))
                    ));
                })
                .expect("application teardown");
            assert_eq!(active.get(), Some(schedule::LIMIT - 2));
            assert_eq!(parked.get(), Some(0));
        })
        .expect("executor completion");
}

#[test]
fn keeps_turn_clock_stable() {
    let stable = Cell::new(None);
    Executor::try_stopped(QUIC)
        .expect("shutdown")
        .try_clean(|session, _: &mut (), _| {
            let driver = session.driver_ref();
            let target = driver.tuned_target(SlotIndex::ZERO).dispatch();
            let ready = driver.ready().make_slot(target).expect("ready slot");
            ready.activate();
            let owner = Clock {
                ready,
                stable: &stable,
            };
            PROPAGATE
                .run(session, owner, TIMEOUT, |app| app.run(()).map(|_| ()))
                .expect("application teardown")
                .expect("application drive");
        })
        .expect("executor completion");
    assert_eq!(stable.get(), Some(true));
}

#[test]
fn timer_ties() {
    let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
    Executor(source, QUIC)
        .try_clean(|session, _: &mut (), _| {
            let driver = session.driver_ref();
            let timer = driver.timer();
            let start = Deadline::from(driver.clock().now());
            let due = start.try_add(Duration::from_secs(1)).expect("deadline");
            let alarms = [(); 2].map(|_| timer.try_alarm().expect("alarm"));
            let target = driver.tuned_target(SlotIndex::ZERO).dispatch();
            let ready = array::from_fn(|_| driver.ready().make_slot(target).expect("ready slot"));
            for (alarm, slot) in alarms.iter().zip(&ready) {
                alarm.arm(due, slot.target().into());
            }
            let polls = Cell::new(Some(0));
            let first = Cell::new(None);
            let owner = Cascade::<2, 0> {
                ready,
                polls: &polls,
                first: &first,
            };
            PROPAGATE
                .run(session, owner, (start, TIMEOUT), |app| {
                    app.turn(start).expect("early turn").finish().expect("park");
                    assert_eq!(timer.earliest(), Some(due));
                    assert!(!driver.ready().has_ready());
                    Executor((), QUIC)
                        .try_clean(|peer, _: &mut (), _| {
                            let peer = peer.driver_ref();
                            let clock = peer.clock();
                            let held = clock.now();
                            let same = clock.deadline_at(due.into_raw());
                            let slot = Harness::try_root(peer).expect("peer slot");
                            let alarm = peer.timer().try_alarm().expect("peer alarm");
                            alarm.arm(same, slot.target().into());
                            app.turn(due).expect("expiry").finish().expect("park");
                            assert!(timer.earliest().is_none());
                            trigger.fire().expect("shutdown");
                            let _request = app.run((due, TIMEOUT)).expect("deliver and stop");
                            assert_eq!(clock.now(), held);
                            assert_eq!(peer.timer().earliest(), Some(same));
                            assert!(!peer.ready().has_ready());
                        })
                        .expect("peer retirement");
                })
                .expect("application teardown");
            assert_eq!(first.get(), Some(0));
            assert_eq!(polls.get(), Some(2));
        })
        .expect("driver retirement");
}

#[test]
fn retains_deferred_event() {
    let calls = Cell::new(Some(0));
    let fired = Cell::new(None);
    let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut reports = Reports::new::<route::Route>(QUIC, []);
    Executor(source, QUIC)
        .try_run(&mut reports, |session, _: &mut (), _| {
            let (socket, address) = {
                let driver = session.driver();
                let (socket, address) = Install::bind_udp(
                    driver,
                    ([127, 0, 0, 1], 0).into(),
                    socket::Config::<false>::for_datagram(None),
                )
                .expect("bind datagram socket");
                let target = driver
                    .driver_ref()
                    .tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
                let flights = driver
                    .storage()
                    .try_flights(flight::Need::<KeyTag<1>>::new(
                        flight::Capacity::fixed::<1>(),
                    ))
                    .expect("receive flight");
                let slots = flights.slots();
                drop(slots.recv(driver, &socket, target).expect("arm receive"));
                (socket, address)
            };
            let peer = UdpSocket::bind("127.0.0.1:0").expect("bind deferred completion peer");
            peer.send_to(b"defer", address)
                .expect("send deferred completion datagram");
            let driven = PROPAGATE.run(
                session,
                Fallback {
                    first: Routes {
                        primary: &Trace::<_, 0>::new(),
                        app: None,
                    },
                    second: Deferred {
                        calls: &calls,
                        shutdown: Cell::new(Some(trigger)),
                        fired: &fired,
                    },
                },
                TIMEOUT,
                |app| app.run(TIMEOUT),
            );
            session.split().1.release(Descriptor::from(socket));
            assert!(
                matches!(driven, Ok(Ok(_))),
                "application drive and teardown"
            );
            fired.take().expect("trigger consumed").expect("shutdown");
        })
        .expect("executor completion");
    let events = reports.events().expect("native retirement succeeds");
    assert!(
        events.is_empty()
            || matches!(
                events,
                [Reclaimed::Recv {
                    result: Err(error), flow: Flow::Last, ..
                }] if *error == dope_core::Errno::CANCELED
            ),
        "unexpected deferred receive retirement: {events:?}"
    );
    assert_eq!(calls.get(), Some(2));
}
