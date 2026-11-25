use dope_core::{
    driver::life::{creation::Attempt},
    io::{
        fd::handles::Descriptor,
        socket::{self, install::Install},
    },
};
use dope_runtime::executor::session::Completion;
use dope_test::{
    harness::{observe::Trace, scenario::TIMEOUT},
    reclaim::Reports,
};
pub mod common;

use std::{cell::Cell, net::UdpSocket, rc::Rc};

use dope_core::{
    driver::{
        retained::flight,
        route::{self, Epoch, KeyTag, indices::SlotIndex},
        settings::{
            self, Config,
            demands::{Schedule, slots::Slots},
        },
    },
    io::{self},
};
use dope_runtime::{
    executor::{Build as _, session},
    shutdown,
};

use crate::common::{
    runtime::executor::turns::*,
    scenario::{dispatch, rt::Configured},
};

#[test]
fn bounds_ready_cascade() {
    let mut finish = Completion::new();
    let polls = Rc::new(Cell::new(Some(0)));
    let first = Rc::new(Cell::new(None));
    let config = Configured::quic::<2, 8>()
        .config()
        .with_domains(settings::Domain::ONE);
    stopped(config, |_, mut session| {
        let driver = session.driver().driver_ref();
        let target = driver
            .targets::<KeyTag<254>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .dispatch();
        let ready = (driver.ready().make_slot(target)).expect("ready slot");
        ready.activate();
        session
            .with_quiesce(
                &mut finish,
                dispatch::Builder::new(Cascade {
                    polls: Rc::clone(&polls),
                    first: Rc::clone(&first),
                    stop: 4,
                })
                .ready::<KeyTag<254>>(ready),
                TIMEOUT,
                |app| app.run().map(|_| ()),
            )
            .expect("application teardown")
            .expect("application drive");
    });

    assert_eq!(first.get(), Some(2));
    assert_eq!(polls.get(), Some(4));
}

#[test]
fn preserves_root_and_park_admission() {
    let mut finish = Completion::new();
    let activated = Cell::new(None);
    let parked = Cell::new(None);
    let config = Configured::quic::<2, 8>()
        .config()
        .with_domains(settings::Domain::ONE);
    stopped(config, |_, mut session| {
        let driver = session.driver().driver_ref();
        let target = driver
            .targets::<KeyTag<254>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .dispatch();
        let ready = driver.ready().make_slot(target).expect("ready slot");
        ready.activate();
        let result = session
            .with_quiesce(
                &mut finish,
                dispatch::Builder::new(Saturate {
                    activated: &activated,
                    parked: &parked,
                })
                .ready::<KeyTag<254>>(ready),
                TIMEOUT,
                |app| {
                    matches!(
                        app.drive_until(Admitted),
                        Ok(std::ops::ControlFlow::Break(true))
                    )
                },
            )
            .expect("application teardown");
        assert!(result);
        assert_eq!(
            activated.get(),
            Some(dope_core::driver::schedule::LIMIT - 2)
        );
        assert_eq!(parked.get(), Some(0));
    });
}

#[test]
fn preserves_ready_storm() {
    let mut finish = Completion::new();
    let polls = Rc::new(Cell::new(Some(0)));
    let first = Rc::new(Cell::new(None));
    let config = Configured::quic::<2, 8>()
        .config()
        .with_domains(settings::Domain::ONE);
    let sched = settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        Slots::fixed::<300>(),
        config.schedule().timers(),
    ));
    let config = config.set_schedule(sched);
    stopped(config, |_, mut session| {
        let driver = session.driver().driver_ref();
        let space = driver.targets::<KeyTag<254>>();
        let targets = [space.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch(); 300];
        let slots = (targets
            .iter()
            .copied()
            .map(|target| driver.ready().make_slot(target))
            .collect::<Result<Vec<_>, _>>()
            .map(Vec::into_boxed_slice))
        .expect("ready slots");
        for slot in &slots {
            slot.activate();
        }
        session
            .with_quiesce(
                &mut finish,
                dispatch::Builder::new(Storm {
                    polls: Rc::clone(&polls),
                    first: Rc::clone(&first),
                })
                .ready_set::<KeyTag<254>>(slots),
                TIMEOUT,
                |app| app.run().map(|_| ()),
            )
            .expect("application teardown")
            .expect("application drive");
    });

    assert_eq!(first.get(), Some(256));
    assert_eq!(polls.get(), Some(300));
}

#[test]
fn keeps_turn_clock_stable() {
    let mut finish = Completion::new();
    let stable = Rc::new(Cell::new(None));
    let config = Configured::quic::<2, 8>()
        .config()
        .with_domains(settings::Domain::ONE);
    stopped(config, |_, mut session| {
        let driver = session.driver().driver_ref();
        let target = driver
            .targets::<KeyTag<254>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .dispatch();
        let ready = (driver.ready().make_slot(target)).expect("ready slot");
        ready.activate();
        session
            .with_quiesce(
                &mut finish,
                dispatch::Builder::new(Clock {
                    stable: Rc::clone(&stable),
                })
                .ready::<KeyTag<254>>(ready),
                TIMEOUT,
                |app| app.run().map(|_| ()),
            )
            .expect("application teardown")
            .expect("application drive");
    });

    assert_eq!(stable.get(), Some(true));
}

#[test]
fn retains_deferred_event() {
    let mut create = Attempt::new();
    let mut finish = Completion::new();
    let mut calls = Some(0);
    let mut fired = None;
    let config = Configured::quic::<2, 8>()
        .config()
        .with_domains(settings::Domain::ONE);
    let pair = (shutdown::Pair::new()).expect("shutdown pair");
    let (source, trigger) = pair.split();
    let executor = ().try_build(&mut create, config);
    assert!(executor.is_ok(), "executor");
    let Some(executor) = executor.ok() else {
        return;
    };
    let executor = executor.poll(
        source,
        <shutdown::Source as dope_runtime::executor::Startup>::INTEREST,
    );
    assert!(executor.is_ok(), "register shutdown");
    let Some(executor) = executor.ok() else {
        return;
    };
    let mut reports = Reports::new::<route::Route>(config, []);

    {
        let generation = executor;
        let mut teardown = dope_core::driver::life::domain::Teardown::default();
        let result = dope_runtime::executor::enter(
            generation,
            &mut teardown,
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let (socket, address) =
                    {
                        let mut driver = session.driver();
                        let (socket, address) = (Install::bind_udp(
                            driver.reborrow(),
                            ([127, 0, 0, 1], 0).into(),
                            socket::Config::for_datagram(None),
                        ))
                        .expect("bind datagram socket");
                        let target = driver
                            .driver_ref()
                            .targets::<KeyTag<1>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL);
                        let flights =
                            (driver.storage.reborrow().try_flights(
                                flight::Need::<KeyTag<1>>::new(flight::Capacity::fixed::<1>()),
                            ))
                            .expect("receive flight");
                        let slots = flights.slots();
                        let flight =
                            (slots.recv(driver.reborrow(), &socket, target)).expect("arm receive");
                        drop(flight);
                        (socket, address)
                    };

                let peer = (UdpSocket::bind("127.0.0.1:0")).expect("bind deferred completion peer");
                assert!(
                    peer.send_to(b"defer", address).is_ok(),
                    "send deferred completion datagram"
                );
                let driven = session.with_quiesce(
                    &mut finish,
                    Fallback {
                        first: Missing {
                            other_route: &Trace::<_, 0>::new(),
                            app: None,
                        },
                        second: dispatch::Builder::new(Deferred {
                            calls: &mut calls,
                            shutdown: Some(trigger),
                            fired: &mut fired,
                        })
                        .probe::<KeyTag<1>>(),
                    },
                    TIMEOUT,
                    |app| app.run_for(TIMEOUT),
                );

                let mut driver = session.driver();
                Descriptor::from(socket).close(&mut driver);
                let fired = fired.transpose().expect("shutdown");
                assert!(
                    matches!(driven, Ok(Ok(_))),
                    "application drive and teardown"
                );
                assert_eq!(fired, Some(()), "shutdown");
            }),
            |event| reports.push(event),
        );
        let events = reports.events().expect("native retirement succeeds");
        assert!(
            events.is_empty()
                || matches!(
                    events,
                    [io::Reclaimed::Recv {
                        result: Err(error), flow: io::event::batch::Flow::Last, ..
                    }] if *error == dope_core::Errno::CANCELED
                ),
            "unexpected deferred receive retirement: {events:?}"
        );

        assert!(result.is_ok(), "runtime completion dispatch");

        assert_eq!(calls, Some(2));
    };
}

fn stopped(
    config: Config,
    run: impl for<'scope, 'life, 'p, 'd> FnOnce(
        dope_core::driver::storage::Loan<'life, 'p, 'd, ()>,
        session::Session<'scope, 'life, 'd, shutdown::Source>,
    ),
) {
    let mut create = Attempt::new();
    let pair = (shutdown::Pair::new()).expect("shutdown pair");
    let (source, trigger) = pair.split();
    assert!(trigger.fire().is_ok(), "fire shutdown");
    let executor = ().try_build(&mut create, config);
    assert!(executor.is_ok(), "executor");
    let Some(executor) = executor.ok() else {
        return;
    };
    let executor = executor.poll(
        source,
        <shutdown::Source as dope_runtime::executor::Startup>::INTEREST,
    );
    assert!(executor.is_ok(), "register shutdown");
    let Some(executor) = executor.ok() else {
        return;
    };
    let mut reports = Vec::new();

    assert!(
        {
            let generation = executor;
            let mut teardown = dope_core::driver::life::domain::Teardown::default();
            dope_runtime::executor::enter(
                generation,
                &mut teardown,
                (),
                dope_test::scope::Run::new(run),
                |event| reports.push(event),
            )
            .is_ok()
        },
        "runtime turn"
    );
    assert!(
        reports.is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
