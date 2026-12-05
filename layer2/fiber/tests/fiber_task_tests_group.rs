use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use std::{cell::Cell, mem::MaybeUninit, pin::Pin, rc::Rc};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::Readiness,
    settings::Config,
};
use dope::core::executor::task::{
    Ready,
    context::{Context, wake::RootWaker},
};
use dope::manifold::timing::Throughput;
use dope_test::{alloc, alloc::Tracker};
use o3::{base::num::Epoch, depot::array::Len, mem::slot::raw::Vacant};

pub mod common;

use core::array::from_fn;

use dope::core::executor::task::group::Group;

use crate::common::schedule::tasks::fixtures::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn self_wake_waits_for_turn() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let target = root.target();
            let polls = Rc::new(Cell::new(0));
            let mut storage = MaybeUninit::uninit();
            let group = Group::try_with(
                Vacant::new(&mut storage),
                RootWaker::from(target),
                [SelfWake(Rc::clone(&polls))],
            );
            let mut group = group.expect("group domain");
            let mut group = Pin::new(group.get_mut());

            {
                let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                let mut output = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut output));
                assert!(drain.next().is_none());
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::ZERO);
                drop(report);
                assert_eq!(polls.get(), 1);
                let _ = root.take();
                let mut output = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut output));
                assert!(drain.next().is_none());
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::ZERO);
                drop(report);
                assert_eq!(polls.get(), 2);
            };
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn polls_ready_members() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let target = root.target();
            let parent = RootWaker::from(target);
            let polls1 = Rc::new(Cell::new(0));
            let polls2 = Rc::new(Cell::new(0));
            let wake1 = Rc::new(Cell::new(None));
            let wake2 = Rc::new(Cell::new(None));
            let mut storage = MaybeUninit::uninit();
            let group = Group::<WakeProbe<'_>, 2>::try_new(Vacant::new(&mut storage), parent);
            let group = (group).expect("group allocation");
            group.with_pin(|mut group| {
                let (allocs, bytes) = Tracker::during(|| {
                    for (polls, wake) in [(&polls1, &wake1), (&polls2, &wake2)] {
                        group
                            .as_mut()
                            .vacant()
                            .expect("group vacancy")
                            .insert(WakeProbe {
                                polls: Rc::clone(polls),
                                wake: Rc::clone(wake),
                            });
                    }
                });
                assert_eq!((allocs, bytes), (0, 0));
                assert_eq!((polls1.get(), polls2.get()), (0, 0));
                assert!(matches!(root.take(), Readiness::Ready));

                {
                    let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_ready(&mut context, Vacant::new(&mut output));
                    assert!(drain.next().is_none());
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == Len::ZERO);
                    drop(report);
                    assert_eq!((polls1.get(), polls2.get()), (1, 1));
                    let wake = wake1.take();
                    let wake = (wake).expect("first wake");
                    wake.wake();
                    let _ = root.take();
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_ready(&mut context, Vacant::new(&mut output));
                    assert!(drain.next().is_none());
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == Len::ZERO);
                    drop(report);
                    assert_eq!((polls1.get(), polls2.get()), (2, 1));
                };
            });
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn stale_wake_misses_reuse() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let target = root.target();
            let parent = RootWaker::from(target);
            let stale = Rc::new(Cell::new(None));
            let drops = Rc::new(Cell::new(0));
            let polls1 = Rc::new(Cell::new(0));
            let mut storage = MaybeUninit::uninit();
            let group = Group::try_with(
                Vacant::new(&mut storage),
                parent,
                [CaptureReady {
                    wake: Rc::clone(&stale),
                    drops: Rc::clone(&drops),
                    polls: Rc::clone(&polls1),
                    ready: Rc::new(Cell::new(true)),
                    output: 7,
                }],
            );
            let mut group = group.expect("group allocation");
            let mut group = Pin::new(group.get_mut());
            {
                let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                let mut output = None;
                let mut state = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut state));
                for value in drain.by_ref() {
                    assert_eq!(drops.get(), 1);
                    output = Some(value);
                }
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
                drop(report);
                assert_eq!(output, Some(7));
                assert!(group.len() == Len::ZERO);
                let stale = stale.take();
                let stale = (stale).expect("stale child wake");

                let current = Rc::new(Cell::new(None));
                let drops2 = Rc::new(Cell::new(0));
                let polls2 = Rc::new(Cell::new(0));
                let ready2 = Rc::new(Cell::new(false));
                let vacant = group.as_mut().vacant();
                let vacant = (vacant).expect("replacement group vacancy");
                vacant.insert(CaptureReady {
                    wake: Rc::clone(&current),
                    drops: Rc::clone(&drops2),
                    polls: Rc::clone(&polls2),
                    ready: Rc::clone(&ready2),
                    output: 9,
                });
                let mut output = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut output));
                assert!(drain.next().is_none());
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::ZERO);
                drop(report);
                assert_eq!(polls2.get(), 1);
                assert_eq!(drops2.get(), 0);

                stale.wake();
                let _ = root.take();
                let mut output = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut output));
                assert!(drain.next().is_none());
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::ZERO);
                drop(report);
                assert_eq!(polls2.get(), 1);

                ready2.set(true);
                let current = current.take();
                let current = (current).expect("replacement child wake");
                current.wake();
                let _ = root.take();
                let mut next = None;
                let mut state = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut state));
                for value in drain.by_ref() {
                    next = Some(value);
                }
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
                drop(report);
                assert_eq!(next, Some(9));
                assert_eq!(drops2.get(), 1);
            };
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn hot_path_allocates_none() {
    let mut reports = Events::default();

    Executor((), Config::for_profile::<Throughput>()).run(
        &mut reports,
        |session| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let core = driver.driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = core
                .ready()
                .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch());
            let root = (root).expect("ready slot");
            let target = root.target();
            let parent = RootWaker::from(target);
            let mut storage = MaybeUninit::uninit();
            let measured = Tracker::begin();
            let group = Group::<Ready<usize>, 16>::try_with(
                Vacant::new(&mut storage),
                parent,
                from_fn(Ready::new),
            );
            let usage = measured.finish();
            assert_eq!((usage.allocations, usage.allocated_bytes), (0, 0));
            let mut group = group.expect("inline group allocation");
            let mut group = Pin::new(group.get_mut());
            assert!(group.len() == Len::MAX);
            assert!(group.is_ready());
            assert!(group.as_mut().vacant().is_none());
            assert!(matches!(root.take(), Readiness::Ready));
            let mut next = 0;

            let (allocs, bytes) = {
                let mut context = Context::new(target, turn.turn().app(), &mut *driver);
                Tracker::during(|| {
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_ready(&mut context, Vacant::new(&mut output));
                    for value in drain.by_ref() {
                        assert_eq!(value, next);
                        next += 1;
                    }
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == Len::MAX);
                    drop(report);
                    assert!(group.len() == Len::ZERO);
                    let vacant = group.as_mut().vacant();
                    let vacant = (vacant).expect("reused group vacancy");
                    vacant.insert(Ready::new(16));
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_ready(&mut context, Vacant::new(&mut output));
                    for value in drain.by_ref() {
                        assert_eq!(value, next);
                        next += 1;
                    }
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
                    drop(report);
                })
            };
            assert_eq!((allocs, bytes), (0, 0));
            assert_eq!(next, 17);
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}
