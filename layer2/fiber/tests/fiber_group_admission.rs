use dope::manifold::timing::Throughput;
use dope_test::harness::Executor;
use dope_test::reclaim::Events;
use o3::base::num::Epoch;
use std::{cell::Cell, mem::MaybeUninit, pin::Pin, time::Instant};

use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::{self, clock::Sample},
    settings::Config,
};
use dope::core::executor::task::{
    Ready,
    context::{Context, wake::RootWaker},
    group::Group,
};
use o3::{depot::array::Len, mem::slot};

pub mod common;

#[test]
fn transfers_one_credit() {
    {
        let config = Config::for_profile::<Throughput>();
        let mut reports = Events::default();
        Executor((), config).run(
            &mut reports,
            |core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(Instant::now()));
                let driver = context.context();
                let core = driver.driver_ref();
                let root = core
                    .ready()
                    .make_slot(
                        core.targets::<KeyTag<0>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("root");
                let mut storage = MaybeUninit::uninit();
                let mut group = Group::try_with(
                    slot::raw::Vacant::new(&mut storage),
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
                            .drive_admit(admit, slot::raw::Vacant::new(&mut output));
                        for () in drain.by_ref() {
                            done += 1;
                        }
                        let (report, _) = drain.finish();
                        assert!(report.error.is_none());
                        assert!(report.completed() == Len::exact::<1>());
                        drop(report);
                    }
                    assert_eq!(done, expected);
                    assert_eq!(work.remaining(), 0);
                }
                assert!(!group.is_ready());
            },
            |native| native.expect("driver lifecycle"),
        );
        reports.assert_empty();
    }
}

#[test]
fn seed_failure_drops() {
    use core::array::from_fn;

    use crate::common::schedule::tasks::fixtures::{OwnedOnce, Tight};

    {
        let config = Config::for_profile::<Tight>();
        let mut reports = Events::default();
        Executor((), config).run(
            &mut reports,
            |core| {
                let driver = core.driver();
                let core = driver.driver_ref();
                let targets = core.targets::<KeyTag<0>>();
                let root = core
                    .ready()
                    .make_slot(targets.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch())
                    .expect("parent ready slot");
                let parent = RootWaker::from(root.target());
                let polls = Cell::new(0);
                let drops = Cell::new(0);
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
                    let failed = Group::<_, 2>::try_with(
                        slot::raw::Vacant::new(&mut two),
                        parent,
                        from_fn(|_| OwnedOnce {
                            polls: &polls,
                            drops: &drops,
                            pending: true,
                            value: 0,
                        }),
                    );
                    let error = failed.err().expect("group exceeded ready capacity");
                    assert!(matches!(
                        error.domain(),
                        schedule::ready::task::Error::Capacity { requested: need, available: have }
                            if (need.get(), *have) == if blocked { (1, 0) } else { (2, 1) }
                    ));
                    assert_eq!((polls.get(), drops.get()), (0, if blocked { 4 } else { 2 }));
                }
                let mut one = MaybeUninit::uninit();
                let group = Group::try_with(
                    slot::raw::Vacant::new(&mut one),
                    parent,
                    [OwnedOnce {
                        polls: &polls,
                        drops: &drops,
                        pending: true,
                        value: 0,
                    }],
                )
                .expect("admissions restored");
                assert_eq!((polls.get(), drops.get()), (0, 4));
                drop(group);
                assert_eq!((polls.get(), drops.get()), (0, 5));
            },
            |native| native.expect("driver lifecycle"),
        );
        reports.assert_empty();
    }
}

#[test]
fn seed_partial_drop() {
    use std::{array::from_fn, rc::Rc};

    use crate::common::schedule::tasks::fixtures::CaptureReady;

    {
        let config = Config::for_profile::<Throughput>();
        let mut reports = Events::default();
        Executor((), config).run(
            &mut reports,
            |core| {
                let (_, context, schedule) = core.split();
                let turn = schedule.begin_at(Sample::new(Instant::now()));
                let driver = context.context();
                let core = driver.driver_ref();
                let root = core
                    .ready()
                    .make_slot(
                        core.targets::<KeyTag<0>>()
                            .bind(SlotIndex::ZERO, Epoch::INITIAL)
                            .dispatch(),
                    )
                    .expect("parent ready slot");
                let polls = Rc::new(Cell::new(0));
                let drops = Rc::new(Cell::new(0));
                let wake = Rc::new(Cell::new(None));
                let stale = {
                    let mut storage = MaybeUninit::uninit();
                    let mut group = Group::<_, 2>::try_with(
                        slot::raw::Vacant::new(&mut storage),
                        RootWaker::from(root.target()),
                        from_fn(|index| CaptureReady {
                            wake: Rc::clone(&wake),
                            drops: Rc::clone(&drops),
                            polls: Rc::clone(&polls),
                            ready: Rc::new(Cell::new(index == 0)),
                            output: index as u8,
                        }),
                    )
                    .expect("group");
                    let mut group = Pin::new(group.get_mut());
                    let retired = {
                        let mut context =
                            Context::new(root.target(), turn.turn().app(), &mut *driver);
                        let mut output = MaybeUninit::uninit();
                        let mut drain = group
                            .as_mut()
                            .drive_ready(&mut context, slot::raw::Vacant::new(&mut output));
                        let value = drain.next().expect("completed output");
                        assert_eq!((value, drops.get()), (0, 1));
                        let retired = wake.take().expect("completed wake");
                        assert!(drain.next().is_none());
                        let (report, _) = drain.finish();
                        assert!(report.error.is_none());
                        assert!(report.completed() == Len::exact::<1>());
                        drop(report);
                        retired
                    };
                    assert!(group.len() == Len::exact::<1>());
                    assert_eq!((polls.get(), drops.get()), (2, 1));
                    group
                        .as_mut()
                        .vacant()
                        .expect("completed slot")
                        .insert(CaptureReady {
                            wake: Rc::clone(&wake),
                            drops: Rc::clone(&drops),
                            polls: Rc::clone(&polls),
                            ready: Rc::new(Cell::new(false)),
                            output: 0,
                        });
                    for retired in [None, Some(retired)] {
                        if let Some(retired) = retired {
                            retired.wake();
                        }
                        let mut context =
                            Context::new(root.target(), turn.turn().app(), &mut *driver);
                        let mut output = MaybeUninit::uninit();
                        let mut drain = group
                            .as_mut()
                            .drive_ready(&mut context, slot::raw::Vacant::new(&mut output));
                        assert!(drain.next().is_none());
                        let (report, _) = drain.finish();
                        assert!(report.error.is_none());
                        assert!(report.completed() == Len::exact::<0>());
                        drop(report);
                        assert_eq!((polls.get(), drops.get()), (3, 1));
                    }
                    wake.take().expect("pending wake")
                };
                assert_eq!((polls.get(), drops.get()), (3, 3));
                let _ = root.take();
                stale.wake();
                assert!(matches!(root.take(), schedule::ready::Readiness::Idle));
            },
            |native| native.expect("driver lifecycle"),
        );
        reports.assert_empty();
    }
}
