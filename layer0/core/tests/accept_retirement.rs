use crate::common::rt::finish;
use std::env::consts::OS;

use dope_core::{
    driver::{
        retained::{accept, arm, flight},
        route::{Epoch, KeyTag, indices::SlotIndex, kind},
        settings,
    },
    io::{
        event::{
            batch::Flow,
            net::accept::{Failure, Outcome},
        },
        socket::{Listener, install::Install},
    },
};
use dope_sys::{io::socket::accept as native, table::registry};

use crate::common::rt::Runtime;

pub mod common;

#[test]
fn failure_provenance() {
    for cause in [
        registry::Failure::Slot,
        registry::Failure::TargetOccupied,
        registry::Failure::TargetFull,
        registry::Failure::FileOccupied,
    ] {
        let failure = Failure::from(native::Error::Registration(cause));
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
    Runtime::quic::<2, 8>()
        .file_slots(settings::FileSlots::fixed::<1, 16>())
        .with_scope(
            |scope| {
                let driver = scope.lifecycle();
                let target = driver
                    .driver_ref()
                    .targets::<KeyTag<0, kind::Accept>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL);
                let logical = target.dispatch().erase_route();
                {
                    let mut state = arm::raw::State::new(target);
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
                let mut lanes =
                    accept::Slots::new(vec![accept::Lane::new(target)].into_boxed_slice());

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
                        let (_, driver, mut schedule) = scope.split();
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
                        let mut state = arm::raw::State::new(target);
                        assert!(matches!(
                            state.begin().expect("state").accept(
                                driver.context(),
                                &flights,
                                &listener
                            ),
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
                    scope.quiesce();
                    assert!(!failure.can_defer(scope.lifecycle()));
                }

                for _ in 0..2 {
                    let mut driver = scope.context();
                    let arming = lanes
                        .get_mut(0)
                        .expect("accept lane")
                        .begin()
                        .expect("idle lane");
                    // SAFETY: lanes and listener remain live at their submitted
                    // addresses until this iteration's native quiescence completes.
                    assert!(matches!(
                        unsafe { arming.submit(&mut driver, &flights, &listener) },
                        arm::Submission::Armed
                    ));
                    assert!(matches!(
                        lanes.get_mut(0).expect("accept lane").retire(logical),
                        accept::Retire::Stale
                    ));
                    assert_eq!(lanes.active(), 1);

                    scope.quiesce();
                    assert!(matches!(
                        lanes.get_mut(0).expect("accept lane").retire(logical),
                        accept::Retire::Stale
                    ));
                    lanes = accept::Slots::new(vec![accept::Lane::new(target)].into_boxed_slice());
                    {
                        let pending = flights
                            .accept(
                                scope.context(),
                                &listener,
                                target.operation::<kind::Accept>(),
                            )
                            .expect("detached accept");
                        assert!(!pending.matches(logical));
                        assert!(pending.matches(pending.target()));
                    }
                    assert!(scope.try_boot().is_err());
                    scope.quiesce();
                    scope.quiesce();
                    assert!(scope.try_boot().is_ok());
                }

                let mut state = arm::raw::State::new(target);
                assert!(matches!(
                    state
                        .begin()
                        .expect("state")
                        .accept(scope.context(), &flights, &listener),
                    arm::Submission::Armed
                ));
                state.stop(scope.lifecycle());
                assert!(matches!(
                    state.complete(logical, Flow::Last),
                    arm::Disposition::Discard
                ));
                state.restart();
                assert!(state.begin().is_none());
                scope.quiesce();
                assert!(matches!(
                    state.complete(logical, Flow::Last),
                    arm::Disposition::Discard
                ));
                state.restart();
                assert!(state.begin().is_none());
                dope_core::io::fd::handles::Descriptor::close(listener, scope.lifecycle());
            },
            &mut (),
            finish,
        );
}

#[test]
fn terminal_accept_identity() {
    use common::driver::accept::{Capture, connect};
    use dope_core::executor::session;
    use dope_test::scope::{Driver, Run};
    use std::cell::Cell;

    Driver::new(
        Runtime::quic::<2, 8>()
            .file_slots(settings::FileSlots::fixed::<1, 16>())
            .config(),
    )
    .run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let target = driver
                .driver_ref()
                .targets::<KeyTag<0, kind::Accept>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL);
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, address) =
                Install::adopt_bound(&mut *driver, listener).expect("install listener");
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                    flight::Capacity::fixed::<1>(),
                ))
                .expect("accept flight")
                .slots();
            let mut lanes = accept::Slots::new(vec![accept::Lane::new(target)].into_boxed_slice());
            let observed = Cell::new(None);
            let mut completion = session::Completion::new();
            let failure =
                Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno"));
            {
                let mut driver = session.driver();
                let arming = lanes.get_mut(0).expect("lane").begin().expect("idle");
                // SAFETY: the lane and listener remain pinned until the terminal below.
                assert!(matches!(
                    unsafe { arming.submit(&mut driver, &flights, &listener) },
                    arm::Submission::Armed
                ));
            }
            let (peer, completed) = session
                .with_app(
                    &mut completion,
                    Capture {
                        flights: &flights,
                        done: &observed,
                    },
                    |mut app| connect(&mut app, &observed, address),
                )
                .ok()
                .expect("accept session");
            let (mut retired, flow, outcome) = completed.into_parts();
            assert_eq!(flow, Flow::Last);
            let accepted = match outcome {
                Outcome::Accepted(slot) => Ok(slot),
                Outcome::Failed(error) => Err(error),
            }
            .expect("accepted slot");
            let mut fd = Some(accepted);
            let capacity = Failure::Capacity { close: Ok(()) };
            assert!(!capacity.can_defer(session.scope().lifecycle()));
            let spare = Listener::bind(common::LOCALHOST).expect("outbound listener");
            let (spare, _) =
                Install::adopt_bound(session.driver(), spare).expect("outbound install");
            drop(spare);
            assert!(!capacity.can_defer(session.scope().lifecycle()));
            assert!(session.with_app(&mut completion, (), |_| ()).is_ok());
            assert!(matches!(
                lanes.get_mut(0).expect("lane").retire(retired),
                accept::Retire::Done(accept::Retired::Terminal(_))
            ));
            for _ in 0..2 {
                {
                    let mut driver = session.driver();
                    let arming = lanes.get_mut(0).expect("lane").begin().expect("idle");
                    // SAFETY: the lane and listener remain pinned until quiescence below.
                    assert!(matches!(
                        unsafe { arming.submit(&mut driver, &flights, &listener) },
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
                        // Queue the return; the capacity check must settle it before querying.
                        drop(fd);
                        assert_eq!(
                            capacity.can_defer(session.scope().lifecycle()),
                            OS == "macos"
                        );
                        assert!(
                            !Failure::Capacity {
                                close: Err(dope_core::Errno::BAD_DESCRIPTOR),
                            }
                            .can_defer(session.scope().lifecycle())
                        );
                        true
                    }
                    None => {
                        let spare = Listener::bind(common::LOCALHOST).expect("spare");
                        let (spare, _) =
                            Install::adopt_bound(session.driver(), spare).expect("spare install");
                        dope_core::io::fd::handles::Descriptor::close(
                            spare,
                            session.scope().lifecycle(),
                        );
                        false
                    }
                };
                let (next_peer, completed) = session
                    .with_app(
                        &mut completion,
                        Capture {
                            flights: &flights,
                            done: &observed,
                        },
                        |mut app| connect(&mut app, &observed, address),
                    )
                    .ok()
                    .expect("accept session");
                let (token, flow, outcome) = completed.into_parts();
                assert_eq!(flow, Flow::Last);
                let accepted = match outcome {
                    Outcome::Accepted(slot) => Ok(slot),
                    Outcome::Failed(error) => Err(error),
                }
                .expect("accepted slot");
                assert!(!failure.can_defer(session.scope().lifecycle()));
                let done = match lanes.get_mut(0).expect("lane").retire(token) {
                    accept::Retire::Done(accept::Retired::Terminal(done)) => Some(done),
                    _ => None,
                }
                .expect("terminal lane");
                assert_eq!(
                    done.can_defer(&failure, session.scope().lifecycle()),
                    changed && OS == "linux"
                );
                drop(accepted);
                // A completed close does not replace the backend's local-slot proof.
                assert_eq!(
                    done.can_defer(&capacity, session.scope().lifecycle()),
                    OS == "macos"
                );
                retired = token;
                drop(next_peer);
                assert!(session.with_app(&mut completion, (), |_| ()).is_ok());
            }
            drop(peer);

            {
                let mut driver = session.driver();
                let arming = lanes.get_mut(0).expect("lane").begin().expect("idle");
                // SAFETY: the lane and listener remain pinned through retirement below.
                assert!(matches!(
                    unsafe { arming.submit(&mut driver, &flights, &listener) },
                    arm::Submission::Armed
                ));
            }
            let (peer, completed) = session
                .with_app(
                    &mut completion,
                    Capture {
                        flights: &flights,
                        done: &observed,
                    },
                    |mut app| connect(&mut app, &observed, address),
                )
                .ok()
                .expect("accept session");
            let (token, flow, outcome) = completed.into_parts();
            assert_eq!(flow, Flow::Last);
            lanes.stop(session.scope().lifecycle());
            assert_eq!(lanes.active(), 1);
            assert!(matches!(
                lanes.get_mut(0).expect("lane").retire(token),
                accept::Retire::Done(accept::Retired::Cancelled)
            ));
            assert_eq!(lanes.active(), 0);
            drop(outcome);
            drop(peer);
            assert!(session.with_app(&mut completion, (), |_| ()).is_ok());

            dope_core::io::fd::handles::Descriptor::close(listener, session.scope().lifecycle());
        }),
        &mut (),
        finish,
    );
}

#[test]
fn installed_accept_owner_retires() {
    use dope_core::executor::{drive, session};
    use dope_test::scope::{Driver, Run};
    use std::time::Duration;

    Driver::new(
        Runtime::quic::<2, 8>()
            .file_slots(settings::FileSlots::fixed::<1, 16>())
            .config(),
    )
    .run(
        (),
        Run::new(|_, mut session| {
            let mut driver = session.driver();
            let [first, second] = [0_u16, 1].map(|index| {
                driver
                    .driver_ref()
                    .targets::<KeyTag<0, kind::Accept>>()
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
            });
            let listener = Listener::bind(common::LOCALHOST).expect("listener");
            let (listener, _) =
                Install::adopt_bound(&mut *driver, listener).expect("install listener");
            let flights = driver
                .storage()
                .try_flights(flight::Need::<KeyTag<0, kind::Accept>>::new(
                    flight::Capacity::fixed::<2>(),
                ))
                .expect("accept flights")
                .slots();
            let mut lanes = accept::Slots::new(vec![accept::Lane::new(first)].into_boxed_slice());
            let mut state = arm::raw::State::new(second);
            let arming = lanes.get_mut(0).expect("lane").begin().expect("idle lane");
            // SAFETY: the boxed lane and listener remain at their original addresses
            // through the installed owner's forced native quiescence.
            assert!(matches!(
                unsafe { arming.submit(&mut driver, &flights, &listener) },
                arm::Submission::Armed
            ));
            assert!(matches!(
                state
                    .begin()
                    .expect("state")
                    .accept(&mut driver, &flights, &listener),
                arm::Submission::Armed
            ));
            state.stop(session.scope().lifecycle());
            state.restart();
            assert!(state.begin().is_none());
            assert_eq!(lanes.active(), 1);
            let mut completion = session::Completion::new();
            assert!(matches!(
                session.with_quiesce(
                    &mut completion,
                    common::driver::accept::Owner {
                        lanes: &mut lanes,
                        state: &mut state
                    },
                    Duration::ZERO,
                    |_| (),
                ),
                Err(session::Error::Quiesce {
                    drive: drive::Error::QuiescenceTimeout,
                    ..
                })
            ));
            assert_eq!(lanes.active(), 0);
            state.restart();
            assert!(state.begin().is_some());
            dope_core::io::fd::handles::Descriptor::close(listener, session.scope().lifecycle());
        }),
        &mut (),
        finish,
    );
}
