use o3::base::Either;
use std::{cell::Cell, pin::pin, ptr, rc::Rc, task::Poll};

use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule,
};
use dope_fiber::{
    abi::{
        Ready,
        race::Race,
    },
    context::Context,
};
use dope_test::{alloc, alloc::Tracker};

use crate::common::{
    runtime,
    storage::{
        stores::DropOutput,
        streams::{Producer, State},
    },
};
pub mod common;

use dope_fiber::abi::Join;

use crate::common::schedule::tasks::fixtures::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn awaits_share_ceiling() {
    let mut reports = Vec::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, mut driver| {
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let target = root.target();
            let done = Rc::new(Cell::new(0));
            let observed = Rc::clone(&done);
            let mut fiber = pin!(dope_fiber::abi::Task::new(
                dope_fiber::fiber!('_ => async move {
                    loop {
                        async { Ready::new(()).await }.await;
                        observed.set(observed.get() + 1);
                    }
                })
            ));

            assert!({
                let mut context =
                    ::core::pin::pin!(Context::new(target, turn.turn().app(), driver.reborrow(),));
                Polled::polled(context.as_mut().try_poll(fiber.as_mut()))
                    .expect("poll budget")
                    .is_pending()
            });
            assert_eq!(
                done.get(),
                schedule::LIMIT,
                "entry admits the first descent and subsequent awaits consume credits"
            );
            assert!(turn.turn().app().permit().is_none());
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}

#[test]
fn returns_keep_admission() {
    for failed in [false, true] {
        dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
            dope::manifold::timing::Throughput,
        >())
        .with_turn(
            |turn, driver| {
                for _ in 1..schedule::LIMIT {
                    assert!(turn.turn().app().permit().is_some());
                }
                let core = driver.driver_ref();
                let root = core
                    .ready()
                    .make_slot(
                        core.targets::<KeyTag<0>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("ready slot");
                let entered = Cell::new(0);
                let mapped = Cell::new(0);
                let retained = Rc::new(());
                let mut fiber = pin!(dope_fiber::abi::Task::new(dope_fiber::abi::Map::new(
                    lexical_scope(failed, &entered, Rc::clone(&retained)),
                    |outcome: Result<(), usize>| {
                        mapped.set(mapped.get() + 1);
                        outcome.map(|()| 41)
                    },
                )));
                let outcome = {
                    let context =
                        ::core::pin::pin!(Context::new(root.target(), turn.turn().app(), driver,));
                    context.poll(fiber.as_mut())
                };
                assert_eq!(outcome, Poll::Ready(if failed { Err(7) } else { Ok(41) }));
                assert_eq!(mapped.get(), 1);
                assert_eq!(entered.get(), 2);
                assert_eq!(Rc::strong_count(&retained), 1);
                assert!(turn.turn().app().permit().is_none());
            },
            |_| {},
            runtime::check_scope,
        );
    }
}

#[test]
fn lazy_waits_for_admission() {
    let mut reports = Vec::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, mut driver| {
            for _ in 0..schedule::LIMIT {
                assert!(turn.turn().app().permit().is_some());
            }
            let core = driver.driver_ref();
            let root = core.ready().make_slot(
                core.targets::<KeyTag<0>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch(),
            );
            let root = (root).expect("ready slot");
            let built = Rc::new(Cell::new(0));
            let observed = Rc::clone(&built);
            let mut lazy = pin!(dope_fiber::abi::Task::new(
                dope_fiber::fiber!('_ => async move {
                    observed.set(observed.get() + 1);
                    Ready::new(()).await
                })
            ));
            assert!({
                let mut context = ::core::pin::pin!(Context::new(
                    root.target(),
                    turn.turn().app(),
                    driver.reborrow(),
                ));
                matches!(
                    context.as_mut().try_poll(lazy.as_mut()),
                    dope_fiber::context::PollResult::Exhausted
                )
            });
            assert_eq!(built.get(), 0);
            let entered = Cell::new(0);
            let retained = Rc::new(());
            let mut lexical = pin!(dope_fiber::abi::Task::new(lexical_scope(
                false,
                &entered,
                Rc::clone(&retained),
            )));
            assert!({
                let context = ::core::pin::pin!(Context::new(
                    root.target(),
                    turn.turn().app(),
                    driver.reborrow(),
                ));
                matches!(
                    context.try_poll(lexical.as_mut()),
                    dope_fiber::context::PollResult::Exhausted
                )
            });
            assert_eq!(entered.get(), 0);
            assert_eq!(Rc::strong_count(&retained), 2);
            assert!(turn.turn().app().permit().is_none());
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}

#[test]
fn owned_retains_state() {
    for complete in [false, true] {
        dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
            dope::manifold::timing::Throughput,
        >())
        .with_turn(
            |turn, mut driver| {
                let core = driver.driver_ref();
                let root = core
                    .ready()
                    .make_slot(
                        core.targets::<KeyTag<0>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("ready slot");
                let polls = Cell::new(0);
                let drops = Cell::new(0);
                {
                    let mut task = pin!(dope_fiber::abi::Task::new(OwnedOnce {
                        polls: &polls,
                        drops: &drops,
                        pending: true,
                        value: 41,
                    }));
                    {
                        let mut context = ::core::pin::pin!(Context::new(
                            root.target(),
                            turn.turn().app(),
                            driver.reborrow(),
                        ));
                        assert_eq!(context.as_mut().poll(task.as_mut()), Poll::Pending);
                        assert_eq!((polls.get(), drops.get()), (1, 0));
                        if complete {
                            assert_eq!(context.as_mut().poll(task.as_mut()), Poll::Ready(41));
                            assert_eq!((polls.get(), drops.get()), (2, 1));
                            assert_eq!(context.poll(task.as_mut()), Poll::Pending);
                            assert_eq!((polls.get(), drops.get()), (2, 1));
                        }
                    };
                    if !complete {
                        for _ in 1..schedule::LIMIT {
                            assert!(turn.turn().app().permit().is_some());
                        }
                        {
                            let context = ::core::pin::pin!(Context::new(
                                root.target(),
                                turn.turn().app(),
                                driver.reborrow(),
                            ));
                            assert!(matches!(
                                context.try_poll(task.as_mut()),
                                dope_fiber::context::PollResult::Exhausted
                            ));
                        };
                        assert_eq!((polls.get(), drops.get()), (1, 0));
                    }
                }
                assert_eq!(drops.get(), 1);
            },
            |_| {},
            runtime::check_scope,
        );
    }
}

#[test]
fn pins_preserve_admission() {
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, driver| {
            for _ in 1..schedule::LIMIT {
                assert!(turn.turn().app().permit().is_some());
            }
            let core = driver.driver_ref();
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let mut fiber = pin!(dope_fiber::abi::Task::new(Ready::new(7)));
            let mut borrowed = pin!(dope_fiber::abi::Task::new(fiber.as_mut()));
            {
                let mut context =
                    ::core::pin::pin!(Context::new(root.target(), turn.turn().app(), driver,));
                assert_eq!(context.as_mut().poll(borrowed.as_mut()), Poll::Ready(7));
            };
        },
        |_| {},
        runtime::check_scope,
    );
}

#[test]
fn stream_admission_retires_once() {
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, mut driver| {
            let core = driver.driver_ref();
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let state = State::default();
            {
                let mut stream = pin!(dope_fiber::abi::Task::new(Producer::new(&state, true, 7)));
                for (expected, count, dropped) in [
                    (Poll::Pending, 1, 0),
                    (Poll::Ready(Some(Ok(7))), 2, 0),
                    (Poll::Ready(None), 3, 1),
                    (Poll::Ready(None), 3, 1),
                ] {
                    let mut parent = pin!(dope_fiber::abi::Task::new(
                        dope_fiber::abi::PollFn::admitted(|mut admit| {
                            let original = ptr::from_ref(admit.context().as_ref().get_ref());
                            let (poll, context) = admit.poll_next(stream.as_mut());
                            assert!(ptr::eq(original, context.as_ref().get_ref()));
                            Poll::Ready(poll)
                        })
                    ));
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        let result = {
                            let context = ::core::pin::pin!(Context::new(
                                root.target(),
                                work,
                                driver.reborrow(),
                            ));
                            context.poll(parent.as_mut())
                        };
                        assert_eq!(result, Poll::Ready(expected));
                        assert_eq!(work.remaining(), 0);
                    }
                    assert_eq!((state.polls.get(), state.drops.get()), (count, dropped));
                }
            }
            assert_eq!(state.drops.get(), 1);
        },
        |_| {},
        runtime::check_scope,
    );
}

#[test]
fn nested_completion() {
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, mut driver| {
            let core = driver.driver_ref();
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let drops = Rc::new(Cell::new(0));
            let polls = Rc::new(Cell::new(0));
            let right = Rc::new(Cell::new(0));
            let pending = PendingCount(Rc::clone(&right));
            let leaf = CaptureReady {
                wake: Rc::new(Cell::new(None)),
                drops: Rc::clone(&drops),
                polls: Rc::clone(&polls),
                ready: Rc::new(Cell::new(true)),
                output: 7,
            };
            let mut fiber = pin!(dope_fiber::abi::Task::new(nested(nested(nested(nested(
                dope_fiber::fiber!('_ => async move {
                    Race::new(leaf, pending).await
                })
            ))))));
            {
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                {
                    let context = ::core::pin::pin!(Context::new(
                        root.target(),
                        work,
                        driver.reborrow(),
                    ));
                    assert!(matches!(
                        context.poll(fiber.as_mut()),
                        Poll::Ready(Either::Left(7))
                    ));
                };
            }
            assert_eq!(drops.get(), 1);
            for _ in 1..schedule::LIMIT {
                assert!(turn.turn().app().permit().is_some());
            }
            assert!(turn.turn().app().permit().is_none());
            {
                let context =
                    ::core::pin::pin!(Context::new(root.target(), turn.turn().app(), driver,));
                assert!(matches!(
                    context.try_poll(fiber.as_mut()),
                    dope_fiber::context::PollResult::Polled(Poll::Pending)
                ));
            };
            assert_eq!(polls.get(), 1);
            assert_eq!(drops.get(), 1);
            assert_eq!(right.get(), 0);
        },
        |_| {},
        runtime::check_scope,
    );
}

#[test]
fn race_restores_left() {
    let mut reports = Vec::new();
    let left = Rc::new(Cell::new(0));
    let right = Rc::new(Cell::new(0));

    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, driver| {
            let mut race = pin!(dope_fiber::abi::Task::new(Race::new(
                PendingCount(Rc::clone(&left)),
                PendingCount(Rc::clone(&right)),
            )));
            let (observed, activity) =
                Tracker::usage(|| poll_twice(race.as_mut(), turn.turn(), driver));
            assert_eq!(
                observed.expect("ready slot"),
                (schedule::LIMIT - 3, [Some(true); 2], true)
            );
            assert_eq!(activity, (0, 0));
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);

    assert_eq!((left.get(), right.get()), (2, 1));
}

#[test]
fn race_resumes_skipped() {
    let mut reports = Vec::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_scope(
        |scope| {
            {
                let (_, context, mut control) = scope.split();
                let core = context.driver_ref();
                let targets = core.targets::<KeyTag<0>>();
                let root = core
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
                let root = (root).expect("ready slot");
                let mut driver = context;
                let left = Rc::new(Cell::new(0));
                let right = Rc::new(Cell::new(0));
                let mut race = pin!(dope_fiber::abi::Task::new(Race::new(
                    Probe {
                        polls: Rc::clone(&left),
                        ready: false,
                    },
                    Probe {
                        polls: Rc::clone(&right),
                        ready: true,
                    },
                )));

                {
                    let turn = control.begin();
                    assert!({
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        {
                            let mut context = ::core::pin::pin!(Context::new(
                                root.target(),
                                work,
                                driver.reborrow(),
                            ));
                            Polled::polled(context.as_mut().try_poll(race.as_mut()))
                                .expect("poll budget")
                                .is_pending()
                        }
                    });
                    assert_eq!((left.get(), right.get()), (1, 0));
                }

                {
                    let turn = control.begin();
                    assert!(matches!(root.take(), schedule::ready::Readiness::Ready));
                    assert!(matches!(
                        {
                            let work = turn.turn().app();
                            let _share = work.share::<{ schedule::LIMIT }>();
                            {
                                let mut context = ::core::pin::pin!(Context::new(
                                    root.target(),
                                    work,
                                    driver.reborrow(),
                                ));
                                Polled::polled(context.as_mut().try_poll(race.as_mut()))
                                    .expect("poll budget")
                            }
                        },
                        Poll::Ready(Either::Right(1))
                    ));
                    assert_eq!((left.get(), right.get()), (1, 1));
                }
            };
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}

#[test]
fn nested_race_restores() {
    let mut reports = Vec::new();
    let recv = Rc::new(Cell::new(0));
    let tick = Rc::new(Cell::new(0));
    let back = Rc::new(Cell::new(0));
    let ready = Rc::new(Cell::new(false));

    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, mut driver| {
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let mut race = pin!(dope_fiber::abi::Task::new(Race::new(
                Race::new(
                    StateProbe {
                        polls: Rc::clone(&recv),
                        ready: Rc::clone(&ready),
                        output: 1,
                    },
                    StateProbe {
                        polls: Rc::clone(&tick),
                        ready: Rc::new(Cell::new(false)),
                        output: 2,
                    },
                ),
                StateProbe {
                    polls: Rc::clone(&back),
                    ready: Rc::new(Cell::new(false)),
                    output: 3,
                },
            )));

            {
                let mut context = ::core::pin::pin!(Context::new(
                    root.target(),
                    turn.turn().app(),
                    driver.reborrow(),
                ));
                assert!(
                    Polled::polled(context.as_mut().try_poll(race.as_mut()))
                        .expect("poll budget")
                        .is_pending()
                );
                assert_eq!((recv.get(), tick.get(), back.get()), (1, 1, 1));

                ready.set(true);
                assert!(matches!(
                    Polled::polled(context.as_mut().try_poll(race.as_mut())).expect("poll budget"),
                    Poll::Ready(Either::Left(Either::Left(1)))
                ));
                assert_eq!((recv.get(), tick.get(), back.get()), (2, 1, 1));
            };
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}

#[test]
fn join_rotates_first() {
    let mut reports = Vec::new();
    let left = Rc::new(Cell::new(0));
    let right = Rc::new(Cell::new(0));

    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, driver| {
            let mut join = pin!(dope_fiber::abi::Task::new(Join::new(
                PendingCount(Rc::clone(&left)),
                PendingCount(Rc::clone(&right)),
            )));
            assert_eq!(
                poll_twice(join.as_mut(), turn.turn(), driver).expect("ready slot"),
                (schedule::LIMIT - 3, [Some(true); 2], true)
            );
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);

    assert_eq!((left.get(), right.get()), (1, 2));
}

#[test]
fn join_retains_completion() {
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, driver| {
            let core = driver.driver_ref();
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("ready slot");
            let output_drops = Rc::new(Cell::new(0));
            let polls = Rc::new(Cell::new(0));
            let drops = Rc::new(Cell::new(0));
            let ready = Rc::new(Cell::new(false));
            {
                let mut join = pin!(dope_fiber::abi::Task::new(Join::new(
                    Ready::new(DropOutput {
                        drops: Rc::clone(&output_drops),
                    }),
                    CaptureReady {
                        wake: Rc::new(Cell::new(None)),
                        drops: Rc::clone(&drops),
                        polls: Rc::clone(&polls),
                        ready: Rc::clone(&ready),
                        output: 9,
                    },
                )));
                let before = turn.turn().app().remaining();
                {
                    let mut context =
                        ::core::pin::pin!(Context::new(root.target(), turn.turn().app(), driver,));
                    assert!(context.as_mut().poll(join.as_mut()).is_pending());
                    assert_eq!(turn.turn().app().remaining(), before - 2);
                    assert_eq!((polls.get(), drops.get(), output_drops.get()), (1, 0, 0));
                    ready.set(true);
                    let Poll::Ready((output, value)) = context.poll(join.as_mut()) else {
                        panic!("joined output");
                    };
                    assert_eq!(value, 9);
                    assert_eq!(turn.turn().app().remaining(), before - 3);
                    assert_eq!((polls.get(), drops.get(), output_drops.get()), (2, 1, 0));
                    drop(output);
                };
            }
            assert_eq!((drops.get(), output_drops.get()), (1, 1));
        },
        |_| {},
        runtime::check_scope,
    );
}
