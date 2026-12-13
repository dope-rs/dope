use dope_test::{harness::Executor, turn::Harness};
use std::{cell::Cell, mem::MaybeUninit, pin::Pin, rc::Rc};

use dope::core::driver::{schedule::ready::Readiness, settings::Config};
use dope::manifold::timing::Throughput;
use dope_fiber::task::{Ready, context::Context, context::wake::RootWaker};
use dope_test::{alloc, alloc::Tracker};
use o3::{depot::array::Len, mem::slot::Vacant};

pub mod common;

use core::array::from_fn;

use dope_fiber::task::group::Group;

use crate::common::schedule::tasks::fixtures::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn self_wake_waits_for_turn() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let target = root.target();
            let polls = Rc::new(Cell::new(0));
            let mut storage = MaybeUninit::uninit();
            let mut group = Group::try_with(
                Vacant::new(&mut storage),
                RootWaker::from(target),
                [SelfWake(Rc::clone(&polls))],
            )
            .expect("group domain");
            let mut group = Pin::new(group.get_mut());
            let mut context = Context::new(target, turn.turn().app(), driver);
            group.as_mut().assert_empty(&mut context);
            assert_eq!(polls.get(), 1);
            let _ = root.take();
            group.as_mut().assert_empty(&mut context);
            assert_eq!(polls.get(), 2);
        })
        .expect("native lifecycle");
}

#[test]
fn polls_ready_members() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let target = root.target();
            let parent = RootWaker::from(target);
            let polls1 = Rc::new(Cell::new(0));
            let polls2 = Rc::new(Cell::new(0));
            let wake1 = Rc::new(Cell::new(None));
            let wake2 = Rc::new(Cell::new(None));
            let mut storage = MaybeUninit::uninit();
            let mut group = Group::<_, 2>::try_new(Vacant::new(&mut storage), parent)
                .expect("group allocation");
            let mut group = Pin::new(group.get_mut());
            Tracker::no_alloc(|| {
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
            assert_eq!((polls1.get(), polls2.get()), (0, 0));
            assert!(matches!(root.take(), Readiness::Ready));
            let mut context = Context::new(target, turn.turn().app(), driver);
            group.as_mut().assert_empty(&mut context);
            assert_eq!((polls1.get(), polls2.get()), (1, 1));
            wake1.take().expect("first wake").wake();
            let _ = root.take();
            group.as_mut().assert_empty(&mut context);
            assert_eq!((polls1.get(), polls2.get()), (2, 1));
        })
        .expect("native lifecycle");
}

#[test]
fn stale_wake_misses_reuse() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let target = root.target();
            let parent = RootWaker::from(target);
            let first = Capture::default();
            let second = Capture::default();
            let ready = Cell::new(true);
            let mut storage = MaybeUninit::uninit();
            let mut group = Group::try_with(
                Vacant::new(&mut storage),
                parent,
                [CaptureReady {
                    state: &first,
                    ready: &ready,
                    output: 7,
                }],
            )
            .expect("group allocation");
            let mut group = Pin::new(group.get_mut());
            let mut context = Context::new(target, turn.turn().app(), driver);
            {
                let mut state = MaybeUninit::uninit();
                let mut drain = group
                    .as_mut()
                    .drive_ready(&mut context, Vacant::new(&mut state));
                assert_eq!(drain.next(), Some(7));
                assert_eq!(first.drops.get(), 1);
                assert!(drain.next().is_none());
                let (report, _) = drain.finish();
                assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
            }
            assert!(group.len() == Len::ZERO);
            let stale = first.wake.take().expect("stale child wake");
            ready.set(false);
            group
                .as_mut()
                .vacant()
                .expect("replacement group vacancy")
                .insert(CaptureReady {
                    state: &second,
                    ready: &ready,
                    output: 9,
                });
            group.as_mut().assert_empty(&mut context);
            assert_eq!((second.polls.get(), second.drops.get()), (1, 0));
            stale.wake();
            let _ = root.take();
            group.as_mut().assert_empty(&mut context);
            assert_eq!(second.polls.get(), 1);
            ready.set(true);
            second.wake.take().expect("replacement child wake").wake();
            let _ = root.take();
            let mut state = MaybeUninit::uninit();
            let mut drain = group
                .as_mut()
                .drive_ready(&mut context, Vacant::new(&mut state));
            assert!(drain.by_ref().eq([9]));
            let (report, _) = drain.finish();
            assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
            drop(report);
            assert_eq!(second.drops.get(), 1);
        })
        .expect("native lifecycle");
}

#[test]
fn hot_path_allocates_none() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|session, (), _| {
            let (_, context, control) = session.split();
            let turn = control.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("ready slot");
            let target = root.target();
            let parent = RootWaker::from(target);
            let mut storage = MaybeUninit::uninit();
            let mut group = Tracker::no_alloc(|| {
                Group::<Ready<usize>, 16>::try_with(
                    Vacant::new(&mut storage),
                    parent,
                    from_fn(Ready::new),
                )
            })
            .expect("inline group allocation");
            let mut group = Pin::new(group.get_mut());
            assert!(group.len() == Len::MAX);
            assert!(group.is_ready());
            assert!(group.as_mut().vacant().is_none());
            assert!(matches!(root.take(), Readiness::Ready));
            let mut context = Context::new(target, turn.turn().app(), driver);
            Tracker::no_alloc(|| {
                for (expected, count) in [(0..16, Len::MAX), (16..17, Len::exact::<1>())] {
                    if expected.start == 16 {
                        assert!(group.len() == Len::ZERO);
                        group
                            .as_mut()
                            .vacant()
                            .expect("reused group vacancy")
                            .insert(Ready::new(16));
                    }
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_ready(&mut context, Vacant::new(&mut output));
                    assert!(drain.by_ref().eq(expected));
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == count);
                }
            });
        })
        .expect("native lifecycle");
}
