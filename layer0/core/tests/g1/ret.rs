use std::env::consts::OS;

use dope_core::{
    dope_sys::io::reactor::{complete::flags::Flow, event::kind},
    driver::{
        retained::{accept, arm},
        route::{KeyTag, Tag, indices::SlotIndex},
        settings::{Config, FileSlots},
    },
    executor::{
        drive,
        session::{Cause, PROPAGATE},
    },
    io::{event::net::accept::Failure, socket::install::Install},
};
use dope_sys::{
    Nonblock,
    io::socket::{Setup, SetupKind, accept::Error},
    table::registry,
};

use dope_test::{
    harness::Executor,
    reclaim::Reports,
    setup::{profile, support::Targets as _},
};

use crate::common::driver::Quiesce as _;
use crate::common::driver::accept::{Capture, Next, Owner};

type Route = KeyTag<0, kind::Accept>;

const CONFIG: Config =
    Config::for_profile::<profile::Datagram<2, 8>>().with_files(FileSlots::fixed::<1, 16>());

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
    let mut reports = Reports::new(CONFIG, [Route::ROUTE]);
    Executor((), CONFIG)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.split().1;
            let target = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
            let logical = target.dispatch().erase_route();
            {
                let mut state = arm::State::new(target);
                assert!(state.begin().is_some());
                assert!(state.begin().is_some());
                assert!(state.begin_retry().is_some());
                assert!(state.begin().is_none());
                assert!(state.begin_retry().is_some());
            }
            let (listener, _) = Owner::listen(driver.context()).expect("listen");
            let mut flights = Owner::try_peers::<1>(driver.context()).expect("accept flight");
            let mut lanes = accept::Slots::new(Box::new([accept::Lane::new(target)]));

            if OS == "linux" {
                let failure =
                    Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno"));
                assert!(!failure.can_defer(driver));
                let (retiring, _) = Owner::listen(driver.context()).expect("retiring listener");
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
                    assert!(matches!(
                        arming.submit(driver.context(), &flights, &listener),
                        arm::Submission::Deferred
                    ));
                    assert_eq!(lanes.active(), 0);
                };
                core.quiesce();
                assert!(!failure.can_defer(core.split().1));
            }

            for _ in 0..2 {
                Owner::arm(core.driver(), &mut lanes, &flights, &listener);
                for quiesce in [false, true] {
                    if quiesce {
                        core.quiesce();
                    }
                    assert!(matches!(
                        lanes
                            .get_mut(0)
                            .expect("lane")
                            .retire(logical, &mut flights),
                        accept::Retire::Stale
                    ));
                    assert_eq!(lanes.active(), 1);
                }
                lanes = accept::Slots::new(Box::new([accept::Lane::new(target)]));
                {
                    let pending = flights
                        .accept(core.driver(), &listener, target.operation::<kind::Accept>())
                        .expect("detached accept");
                    assert!(!pending.matches(logical));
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
            for quiesce in [false, true] {
                if quiesce {
                    core.quiesce();
                }
                assert!(matches!(
                    state.complete(logical, Flow::Last),
                    arm::Disposition::Discard
                ));
                state.restart();
                assert!(state.begin().is_none());
            }
            core.split().1.release(listener);
        })
        .expect("native retirement");
    assert!(reports.events().is_ok(), "{reports:?}");
}

#[test]
fn terminal_accept_identity() {
    use dope_core::io::fd::handles::Descriptor;
    use std::cell::Cell;

    enum Round {
        First,
        Accepted,
        Spare,
        Stop,
    }

    let mut reports = Reports::new(CONFIG, [Route::ROUTE]);
    Executor((), CONFIG)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let target = driver.driver_ref().tuned_target::<Route>(SlotIndex::ZERO);
            let (listener, address) = Owner::listen(driver).expect("listen");
            let mut flights = Owner::try_peers::<1>(driver).expect("accept flight");
            let mut lanes = accept::Slots::new(Box::new([accept::Lane::new(target)]));
            let observed = Cell::new(None);
            let failure =
                Failure::Syscall(dope_core::Errno::try_from(libc::ENFILE).expect("errno"));
            let capacity = Failure::Capacity { close: Ok(()) };
            let mut previous = None;
            let mut held: Option<Descriptor<'_>> = None;
            let mut first = None;
            for round in [Round::First, Round::Accepted, Round::Spare, Round::Stop] {
                Owner::arm(core.driver(), &mut lanes, &flights, &listener);
                if let Some(token) = previous.take() {
                    assert!(matches!(
                        lanes.get_mut(0).expect("lane").retire(token, &mut flights),
                        accept::Retire::Stale
                    ));
                    assert_eq!(lanes.active(), 1);
                }
                match round {
                    Round::Accepted => {
                        let fd = held.take().expect("accepted slot");
                        assert_eq!(SlotIndex::from(fd.slot()), SlotIndex::ZERO);
                        drop(fd);
                        assert_eq!(capacity.can_defer(core.split().1), OS == "macos");
                        assert!(
                            !Failure::Capacity {
                                close: Err(dope_core::Errno::BAD_DESCRIPTOR),
                            }
                            .can_defer(core.split().1)
                        );
                    }
                    Round::Spare => {
                        let (spare, _) = Owner::listen(core.driver()).expect("spare");
                        core.split().1.release(spare);
                    }
                    Round::First | Round::Stop => {}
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
                if matches!(round, Round::Stop) {
                    lanes.stop(core.split().1);
                    assert_eq!(lanes.active(), 1);
                    assert!(matches!(
                        lanes.get_mut(0).expect("lane").retire(token, &mut flights),
                        accept::Retire::Done(accept::Retired::Cancelled)
                    ));
                    assert_eq!(lanes.active(), 0);
                    drop(outcome);
                } else {
                    let accepted = outcome.expect("accepted slot");
                    if matches!(round, Round::First) {
                        assert!(!capacity.can_defer(core.split().1));
                        let (spare, _) = Owner::listen(core.driver()).expect("spare");
                        drop(spare);
                        assert!(!capacity.can_defer(core.split().1));
                        assert!(PROPAGATE.run(core, (), (), |_| ()).is_ok());
                    } else {
                        assert!(!failure.can_defer(core.split().1));
                    }
                    let accept::Retire::Done(accept::Retired::Terminal(done)) =
                        lanes.get_mut(0).expect("lane").retire(token, &mut flights)
                    else {
                        unreachable!("terminal");
                    };
                    if matches!(round, Round::First) {
                        first = Some(peer);
                        held = Some(accepted);
                        previous = Some(token);
                        continue;
                    }
                    let changed = matches!(round, Round::Accepted);
                    assert_eq!(done.can_defer(&failure, core.split().1), changed);
                    drop(accepted);
                    assert_eq!(done.can_defer(&capacity, core.split().1), OS == "macos");
                    previous = changed.then_some(token);
                }
                drop(peer);
                assert!(PROPAGATE.run(core, (), (), |_| ()).is_ok());
                if matches!(round, Round::Spare) {
                    drop(first.take());
                }
            }
            core.split().1.release(listener);
        })
        .expect("native retirement");
    assert!(reports.events().is_ok(), "{reports:?}");
}

#[test]
fn installed_owner_retires() {
    use std::time::Duration;

    let mut reports = Reports::new(CONFIG, [Route::ROUTE]);
    Executor((), CONFIG)
        .try_run(&mut reports, |core, _: &mut (), _| {
            let driver = core.driver();
            let [first, second] = [0_u16, 1].map(|index| {
                driver
                    .driver_ref()
                    .tuned_target::<Route>(SlotIndex::from(index))
            });
            let (listener, _) = Owner::listen(driver).expect("listen");
            let flights = Owner::try_peers::<2>(driver).expect("accept flights");
            let mut lanes = accept::Slots::new(Box::new([accept::Lane::new(first)]));
            let mut state = arm::State::new(second);
            Owner::arm(driver, &mut lanes, &flights, &listener);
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
                        Owner {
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

#[test]
fn retires_partial_request() {
    use crate::common::{
        contract::reclaim::Canceled,
        driver::{Native as _, Received, accept::Accepted},
        rt::thread::STACK,
        wake::Seen,
    };
    use dope_core::executor::{root::Runner as _, session};
    use dope_sys::thread::Join;
    use std::{
        cell::Cell,
        io::{Read as _, Write as _},
        net::{TcpListener, TcpStream},
        time::Duration,
    };

    let listener = TcpListener::bind(crate::common::LOCALHOST).expect("listener");
    let address = listener.local_addr().expect("listen address");
    let timeout = Duration::from_secs(1);
    let mut peer = TcpStream::connect_timeout(&address, timeout).expect("connect");
    peer.write_all(b"G").expect("request prefix");
    Join::scope(
        move || {
            let config = CONFIG.with_files(FileSlots::fixed::<1, 2>());
            let mut reports = Reports::new(config, [crate::common::FRAMEWORK]);
            Executor((), config)
                .try_run(&mut reports, |core, _: &mut (), _| {
                    let driver = core.driver();
                    let (listener, _) =
                        Install::adopt_stream(driver, listener.into()).expect("adopt listener");
                    let target = driver
                        .driver_ref()
                        .tuned_target::<KeyTag<2, kind::Accept>>(SlotIndex::ZERO);
                    let slots = driver
                        .try_slots::<KeyTag<2, kind::Accept>, 1>()
                        .expect("accept slot");
                    let flight = slots
                        .accept(driver, &listener, target.operation())
                        .expect("submit accept");
                    let accepted = Cell::new(None);
                    let count = Cell::new(0);
                    PROPAGATE
                        .run(
                            core,
                            Accepted {
                                listener,
                                flight,
                                result: &accepted,
                                count: &count,
                            },
                            (),
                            |app| app.run_turns(timeout, Seen::new(&count, 1)),
                        )
                        .expect("accept retirement")
                        .expect("accept completion");
                    let fd = accepted.take().expect("accepted stream");
                    let target = core.driver_ref().tuned_target::<KeyTag<1>>(SlotIndex::ZERO);
                    core.driver().submit_recv(&fd, target).expect("receive");
                    let buffer = Cell::new(None);
                    let count = Cell::new(0);
                    let result = PROPAGATE.run(
                        core,
                        Received {
                            sockets: [fd],
                            targets: [target.operation()],
                            buffer: &buffer,
                            count: &count,
                        },
                        Duration::ZERO,
                        |app| {
                            app.run_turns(timeout, Seen::new(&count, 1))
                                .expect("receive prefix");
                            buffer.take().expect("request prefix")
                        },
                    );
                    assert!(matches!(
                        result,
                        Err(session::Error::Quiesce {
                            output,
                            drive: drive::Error::QuiescenceTimeout,
                            disarm: None,
                        }) if output.as_ref() == b"G"
                    ));
                })
                .expect("worker retirement");
            Canceled.network(reports.events().expect("native reclamation"));
        },
        STACK,
        |join| join.finish(),
    )
    .expect("worker join");
    peer.set_read_timeout(Some(timeout)).expect("EOF deadline");
    assert_eq!(peer.read(&mut [0]).expect("closed connection"), 0);
}
