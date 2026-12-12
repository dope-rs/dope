use crate::common::rt::profile;
use dope_core::driver::settings::Config;
use std::env::consts::OS;
use {
    dope_core::dope_sys::io::reactor::{complete::flags::Flow, event::kind},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        retained::{accept, arm, flight},
        route::{KeyTag, Tag, indices::SlotIndex},
        settings,
    },
    executor::{
        drive,
        session::{Cause, PROPAGATE},
    },
    io::{
        event::net::accept::Failure,
        socket::{Listener, install::Install},
    },
};
use dope_sys::{
    Nonblock,
    io::socket::{Setup, SetupKind, accept::Error},
    table::registry,
};

use dope_test::harness::Executor;
use dope_test::reclaim::Reports;

pub mod common;

#[test]
fn failure_provenance() {
    let errno = dope_core::Errno::INVALID_ARGUMENT;
    let failure = Failure::from(Error::Setup(Setup::nonblock(Nonblock::Get(errno))));
    assert_eq!(
        failure,
        Failure::Setup(Setup {
            fault: errno,
            kind: SetupKind::GetFlags
        })
    );
    for cause in [
        registry::Failure::Slot,
        registry::Failure::TargetOccupied,
        registry::Failure::TargetFull,
        registry::Failure::FileOccupied,
    ] {
        let failure = Failure::from(Error::Registration(cause));
        assert_eq!(failure, Failure::Registration(cause));
        assert!(!failure.is_resource());
        assert!(!failure.is_retryable());
    }
    for (failure, resource) in [
        (
            Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno")),
            true,
        ),
        (
            Failure::Syscall(dope_core::Errno::try_from(libc::EMFILE).expect("errno")),
            OS == "macos",
        ),
        (Failure::Capacity { close: Ok(()) }, true),
        (
            Failure::Capacity {
                close: Err(dope_core::Errno::BAD_DESCRIPTOR),
            },
            false,
        ),
    ] {
        assert_eq!(failure.is_resource(), resource, "{failure:?}");
    }
}

#[test]
fn pending_accept_identity() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 16>());
    let mut reports = Reports::new(config, [<KeyTag<0, kind::Accept> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.split().1;
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0, kind::Accept>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let logical = target.dispatch().erase_route();
            {
                let mut state = arm::State::new(target);
                assert!(state.begin().is_some());
                assert!(state.begin().is_some());
                assert!(state.begin_retry().is_some());
                assert!(state.begin().is_none());
                assert!(state.begin_retry().is_some());
            }
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, _) =
                Install::adopt_bound(driver.context(), listener).expect("install listener");
            let flights = driver
                .context()
                .storage()
                .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("accept flight")
                .slots();
            let mut lanes = accept::Slots::new(vec![accept::Lane::new(target)].into_boxed_slice());

            if OS == "linux" {
                let failure =
                    Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno"));
                assert!(!failure.can_defer(driver));
                let retiring = Listener::bind(common::LOCALHOST).expect("retiring listener");
                let (retiring, _) = Install::adopt_bound(driver.context(), retiring)
                    .expect("install retiring listener");
                drop(retiring);
                assert!(failure.can_defer(driver));
                assert!(
                    accept::Readiness::from(driver.driver_ref())
                        .progress()
                        .is_break()
                );
                {
                    let (_, driver, schedule) = core.split();
                    let mut turn = schedule.begin();
                    assert!(matches!(
                        driver.commit(turn.reactor()),
                        Ok(dope_core::driver::result::poll::Commit::Drained)
                    ));
                    assert_eq!(
                        accept::Readiness::from(driver.driver_ref()).progress(),
                        std::ops::ControlFlow::Continue(true)
                    );
                    assert!(failure.can_defer(driver));
                    let mut state = arm::State::new(target);
                    assert!(matches!(
                        state
                            .begin()
                            .expect("state")
                            .accept(driver.context(), &flights, &listener),
                        arm::Submission::Deferred
                    ));
                    assert!(!state.is_live());
                    let arming = lanes
                        .get_mut(0)
                        .expect("accept lane")
                        .begin()
                        .expect("idle lane");
                    // SAFETY: the pinned lane and listener remain live until quiescence.
                    assert!(matches!(
                        unsafe { arming.submit(driver.context(), &flights, &listener) },
                        arm::Submission::Deferred
                    ));
                    assert_eq!(lanes.active(), 0);
                };
                core.quiesce();
                assert!(!failure.can_defer(core.split().1));
            }

            for _ in 0..2 {
                let driver = core.driver();
                let arming = lanes
                    .get_mut(0)
                    .expect("accept lane")
                    .begin()
                    .expect("idle lane");
                // SAFETY: lanes and listener remain live at their submitted
                // addresses until this iteration's native quiescence completes.
                assert!(matches!(
                    unsafe { arming.submit(driver, &flights, &listener) },
                    arm::Submission::Armed
                ));
                assert!(matches!(
                    lanes.get_mut(0).expect("accept lane").retire(logical),
                    accept::Retire::Stale
                ));
                assert_eq!(lanes.active(), 1);

                core.quiesce();
                assert!(matches!(
                    lanes.get_mut(0).expect("accept lane").retire(logical),
                    accept::Retire::Stale
                ));
                lanes = accept::Slots::new(vec![accept::Lane::new(target)].into_boxed_slice());
                {
                    let pending = flights
                        .accept(core.driver(), &listener, target.operation::<kind::Accept>())
                        .expect("detached accept");
                    assert!(!pending.matches(logical));
                    assert!(pending.matches(pending.target()));
                }
                assert!(core.try_boot().is_err());
                core.quiesce();
                core.quiesce();
                assert!(core.try_boot().is_ok());
            }

            let mut state = arm::State::new(target);
            assert!(matches!(
                state
                    .begin()
                    .expect("state")
                    .accept(core.driver(), &flights, &listener),
                arm::Submission::Armed
            ));
            state.stop(core.split().1);
            assert!(matches!(
                state.complete(logical, Flow::Last),
                arm::Disposition::Discard
            ));
            state.restart();
            assert!(state.begin().is_none());
            core.quiesce();
            assert!(matches!(
                state.complete(logical, Flow::Last),
                arm::Disposition::Discard
            ));
            state.restart();
            assert!(state.begin().is_none());
            core.split().1.release(listener);
        })
        .expect("native retirement");
    assert!(reports.events().is_ok(), "{reports:?}");
}

#[test]
fn terminal_accept_identity() {
    use common::driver::accept::{Capture, Next};
    use std::cell::Cell;

    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 16>());
    let mut reports = Reports::new(config, [<KeyTag<0, kind::Accept> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0, kind::Accept>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, address) =
                Install::adopt_bound(driver, listener).expect("install listener");
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("accept flight")
                .slots();
            let mut lanes = accept::Slots::new(vec![accept::Lane::new(target)].into_boxed_slice());
            let observed = Cell::new(None);
            let failure =
                Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno"));
            {
                let driver = core.driver();
                let arming = lanes.get_mut(0).expect("lane").begin().expect("idle");
                // SAFETY: the lane and listener remain pinned until the terminal below.
                assert!(matches!(
                    unsafe { arming.submit(driver, &flights, &listener) },
                    arm::Submission::Armed
                ));
            }
            let (peer, captured) = PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &flights,
                        done: &observed,
                    },
                    (),
                    |app| Next(&observed).connect(app, address).expect("accept peer"),
                )
                .ok()
                .expect("accept session");
            let (mut retired, flow, outcome) = captured.into_batch();
            assert_eq!(flow, Flow::Last);
            let accepted = outcome.expect("accepted slot");
            let mut fd = Some(accepted);
            let capacity = Failure::Capacity { close: Ok(()) };
            assert!(!capacity.can_defer(core.split().1));
            let spare = Listener::bind(common::LOCALHOST).expect("outbound listener");
            let (spare, _) = Install::adopt_bound(core.driver(), spare).expect("outbound install");
            drop(spare);
            assert!(!capacity.can_defer(core.split().1));
            assert!(PROPAGATE.run(core, (), (), |_| ()).is_ok());
            assert!(matches!(
                lanes.get_mut(0).expect("lane").retire(retired),
                accept::Retire::Done(accept::Retired::Terminal(_))
            ));
            for _ in 0..2 {
                {
                    let driver = core.driver();
                    let arming = lanes.get_mut(0).expect("lane").begin().expect("idle");
                    // SAFETY: the lane and listener remain pinned until quiescence below.
                    assert!(matches!(
                        unsafe { arming.submit(driver, &flights, &listener) },
                        arm::Submission::Armed
                    ));
                }
                assert!(matches!(
                    lanes.get_mut(0).expect("lane").retire(retired),
                    accept::Retire::Stale
                ));
                assert_eq!(lanes.active(), 1);
                let changed = match fd.take() {
                    Some(fd) => {
                        assert_eq!(fd.index(), SlotIndex::ZERO);
                        drop(fd);
                        assert_eq!(capacity.can_defer(core.split().1), OS == "macos");
                        assert!(
                            !Failure::Capacity {
                                close: Err(dope_core::Errno::BAD_DESCRIPTOR),
                            }
                            .can_defer(core.split().1)
                        );
                        true
                    }
                    None => {
                        let spare = Listener::bind(common::LOCALHOST).expect("spare");
                        let (spare, _) =
                            Install::adopt_bound(core.driver(), spare).expect("spare install");
                        core.split().1.release(spare);
                        false
                    }
                };
                let (next, captured) = PROPAGATE
                    .run(
                        core,
                        Capture {
                            flights: &flights,
                            done: &observed,
                        },
                        (),
                        |app| Next(&observed).connect(app, address).expect("accept peer"),
                    )
                    .ok()
                    .expect("accept session");
                let (token, flow, outcome) = captured.into_batch();
                assert_eq!(flow, Flow::Last);
                let accepted = outcome.expect("accepted slot");
                assert!(!failure.can_defer(core.split().1));
                let done = match lanes.get_mut(0).expect("lane").retire(token) {
                    accept::Retire::Done(accept::Retired::Terminal(done)) => Some(done),
                    _ => None,
                }
                .expect("terminal lane");
                assert_eq!(
                    done.can_defer(&failure, core.split().1),
                    changed && OS == "linux"
                );
                drop(accepted);
                assert_eq!(done.can_defer(&capacity, core.split().1), OS == "macos");
                retired = token;
                drop(next);
                assert!(PROPAGATE.run(core, (), (), |_| ()).is_ok());
            }
            drop(peer);

            {
                let driver = core.driver();
                let arming = lanes.get_mut(0).expect("lane").begin().expect("idle");
                // SAFETY: the lane and listener remain pinned through retirement below.
                assert!(matches!(
                    unsafe { arming.submit(driver, &flights, &listener) },
                    arm::Submission::Armed
                ));
            }
            let (peer, captured) = PROPAGATE
                .run(
                    core,
                    Capture {
                        flights: &flights,
                        done: &observed,
                    },
                    (),
                    |app| Next(&observed).connect(app, address).expect("accept peer"),
                )
                .ok()
                .expect("accept session");
            let (token, flow, outcome) = captured.into_batch();
            assert_eq!(flow, Flow::Last);
            lanes.stop(core.split().1);
            assert_eq!(lanes.active(), 1);
            assert!(matches!(
                lanes.get_mut(0).expect("lane").retire(token),
                accept::Retire::Done(accept::Retired::Cancelled)
            ));
            assert_eq!(lanes.active(), 0);
            drop(outcome);
            drop(peer);
            assert!(PROPAGATE.run(core, (), (), |_| ()).is_ok());

            core.split().1.release(listener);
        })
        .expect("native retirement");
    assert!(reports.events().is_ok(), "{reports:?}");
}

#[test]
fn installed_owner_retires() {
    use std::time::Duration;

    let config = Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<1, 16>());
    let mut reports = Reports::new(config, [<KeyTag<0, kind::Accept> as Tag>::ROUTE]);
    Executor((), config)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let [first, second] = [0_u16, 1].map(|index| {
                driver
                    .driver_ref()
                    .targets::<KeyTag<0, kind::Accept>>()
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
            });
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, _) = Install::adopt_bound(driver, listener).expect("install listener");
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                    flight::Capacity::fixed::<2>(),
                ))
                .expect("accept flights")
                .slots();
            let mut lanes = accept::Slots::new(vec![accept::Lane::new(first)].into_boxed_slice());
            let mut state = arm::State::new(second);
            let arming = lanes.get_mut(0).expect("lane").begin().expect("idle lane");
            // SAFETY: the boxed lane and listener remain at their original addresses
            // through the installed owner's forced native quiescence.
            assert!(matches!(
                unsafe { arming.submit(driver, &flights, &listener) },
                arm::Submission::Armed
            ));
            assert!(matches!(
                state
                    .begin()
                    .expect("state")
                    .accept(driver, &flights, &listener),
                arm::Submission::Armed
            ));
            state.stop(core.split().1);
            state.restart();
            assert!(state.begin().is_none());
            assert_eq!(lanes.active(), 1);
            assert!(matches!(
                PROPAGATE
                    .run(
                        core,
                        common::driver::accept::Owner {
                            lanes: &mut lanes,
                            state: &mut state
                        },
                        Duration::ZERO,
                        |_| (),
                    )
                    .as_ref()
                    .map_err(|failure| failure.cause()),
                Err(Cause::Quiesce {
                    drive: drive::Error::QuiescenceTimeout,
                    ..
                })
            ));
            assert_eq!(lanes.active(), 0);
            state.restart();
            assert!(state.begin().is_some());
            core.split().1.release(listener);
        })
        .expect("native retirement");
    assert!(reports.events().is_ok(), "{reports:?}");
}
