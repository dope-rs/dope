use dope::manifold::timing::Throughput;
use dope_test::{harness::Executor, turn::Harness};
use o3::base::num::Epoch;
use std::{array::from_fn, cell::Cell, mem::MaybeUninit, pin::Pin};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule,
    settings::Config,
};
use dope_fiber::task::{Ready, context::Context, context::wake::RootWaker, group::Group};
use o3::{depot::array::Len, mem::slot};

pub mod common;
use common::schedule::tasks::fixtures::{Capture, CaptureReady, Drain, OwnedOnce, Tight};

#[test]
fn transfers_one_credit() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("root");
            let mut storage = MaybeUninit::uninit();
            let mut group = Group::try_with(
                slot::Vacant::new(&mut storage),
                RootWaker::from(root.target()),
                [Ready::new(()), Ready::new(())],
            )
            .expect("group");
            let mut group = Pin::new(group.get_mut());
            let mut done = 0;
            for expected in 1..=2 {
                let work = turn.turn().app();
                let _share = work.share::<{ schedule::LIMIT }>();
                {
                    let mut context = Context::new(root.target(), work, &mut *driver);
                    let permit = work.permit().expect("first credit");
                    let admit = context.admitted(permit);
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_admit(admit, slot::Vacant::new(&mut output));
                    done += drain.by_ref().count();
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
                }
                assert_eq!(done, expected);
                assert_eq!(work.remaining(), 0);
            }
            assert!(!group.is_ready());
        })
        .expect("driver lifecycle");
}

#[test]
fn seed_failure_drops() {
    Executor((), Config::for_profile::<Tight>())
        .try_clean::<()>(|core, (), _| {
            let core = core.driver().driver_ref();
            let targets = core.targets::<KeyTag<0>>();
            let root = Harness::try_root(core).expect("parent ready slot");
            let parent = RootWaker::from(root.target());
            let polls = Cell::new(0);
            let drops = Cell::new(0);
            let seed = |_| OwnedOnce {
                polls: &polls,
                drops: &drops,
                pending: true,
                value: 0,
            };
            let mut two = MaybeUninit::uninit();
            for blocked in [false, true] {
                let _held = blocked.then(|| {
                    from_fn::<_, 2, _>(|index| {
                        core.ready()
                            .make_slot(
                                targets
                                    .bind(SlotIndex::from(index as u16 + 1), Epoch::INITIAL)
                                    .dispatch(),
                            )
                            .expect("blocking ready slot")
                    })
                });
                let failed =
                    Group::<_, 2>::try_with(slot::Vacant::new(&mut two), parent, from_fn(seed));
                let error = failed.err().expect("group exceeded ready capacity");
                assert!(matches!(
                    error.domain(),
                    schedule::ready::node::Error::Capacity { requested: need, available: have }
                        if (need.get(), *have) == if blocked { (1, 0) } else { (2, 1) }
                ));
                assert_eq!((polls.get(), drops.get()), (0, if blocked { 4 } else { 2 }));
            }
            let mut one = MaybeUninit::uninit();
            let group = Group::<_, 1>::try_with(slot::Vacant::new(&mut one), parent, from_fn(seed))
                .expect("admissions restored");
            assert_eq!((polls.get(), drops.get()), (0, 4));
            drop(group);
            assert_eq!((polls.get(), drops.get()), (0, 5));
        })
        .expect("driver lifecycle");
}

#[test]
fn seed_partial_drop() {
    Executor((), Config::for_profile::<Throughput>())
        .try_clean::<()>(|core, (), _| {
            let (_, context, schedule) = core.split();
            let turn = schedule.begin();
            let driver = context.context();
            let root = Harness::try_root(driver.driver_ref()).expect("parent ready slot");
            let state = Capture::default();
            let ready = [Cell::new(true), Cell::new(false)];
            let stale = {
                let mut storage = MaybeUninit::uninit();
                let mut group = Group::<_, 2>::try_with(
                    slot::Vacant::new(&mut storage),
                    RootWaker::from(root.target()),
                    from_fn(|index| CaptureReady {
                        state: &state,
                        ready: &ready[index],
                        output: index as u8,
                    }),
                )
                .expect("group");
                let mut group = Pin::new(group.get_mut());
                let retired = {
                    let mut context = Context::new(root.target(), turn.turn().app(), &mut *driver);
                    let mut output = MaybeUninit::uninit();
                    let mut drain = group
                        .as_mut()
                        .drive_ready(&mut context, slot::Vacant::new(&mut output));
                    let value = drain.next().expect("completed output");
                    assert_eq!((value, state.drops.get()), (0, 1));
                    let retired = state.wake.take().expect("completed wake");
                    assert!(drain.next().is_none());
                    let (report, _) = drain.finish();
                    assert!(report.error.is_none() && report.completed() == Len::exact::<1>());
                    retired
                };
                assert!(group.len() == Len::exact::<1>());
                assert_eq!((state.polls.get(), state.drops.get()), (2, 1));
                ready[0].set(false);
                group
                    .as_mut()
                    .vacant()
                    .expect("completed slot")
                    .insert(CaptureReady {
                        state: &state,
                        ready: &ready[0],
                        output: 0,
                    });
                for retired in [None, Some(retired)] {
                    if let Some(retired) = retired {
                        retired.wake();
                    }
                    let mut context = Context::new(root.target(), turn.turn().app(), &mut *driver);
                    group.as_mut().assert_empty(&mut context);
                    assert_eq!((state.polls.get(), state.drops.get()), (3, 1));
                }
                state.wake.take().expect("pending wake")
            };
            assert_eq!((state.polls.get(), state.drops.get()), (3, 3));
            let _ = root.take();
            stale.wake();
            assert!(matches!(root.take(), schedule::ready::Readiness::Idle));
        })
        .expect("driver lifecycle");
}
