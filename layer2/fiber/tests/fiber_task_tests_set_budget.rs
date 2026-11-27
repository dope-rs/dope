use std::{cell::Cell, num::NonZeroU32, rc::Rc};

use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::{self, ready::task::owner},
};
use dope_fiber::{context::wake::RootWaker, task::storage::{scope::Brand, set::Tasks}};

pub mod common;
use common::{ runtime,
    schedule::tasks::fixtures::{Domain, PendingCount, set::Owner},
};

#[test]
fn resumes_after_budget() {
    const TASKS: usize = schedule::LIMIT + 2;
    let mut reports = Vec::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_scope(
        |scope| {
            let (_, mut driver, mut control) = scope.split();
            let core = driver.driver_ref();
            let root = core
                .ready()
                .make_slot(
                    core.targets::<KeyTag<0>>()
                        .bind(SlotIndex::ZERO, Epoch::INITIAL)
                        .dispatch(),
                )
                .expect("parent");
            let parent = RootWaker::from(root.target());
            let polls = Rc::new(Cell::new(0));
            Brand::with(|brand| {
                let mut storage = std::pin::pin!(Tasks::<'_, PendingCount, Domain>::try_owned(
                    brand,
                    NonZeroU32::new(TASKS as u32).expect("capacity"),
                    owner::Capacity::new(NonZeroU32::MIN),
                ).expect("tasks"));
                let mut tasks = storage.as_mut().scope();
                for _ in 0..TASKS {
                    let id = tasks
                        .try_insert(PendingCount(Rc::clone(&polls)), parent, Owner(0, 0))
                        .expect("insert");
                    drop(id);
                }
                {
                    let turn = control.begin();
                    assert!(matches!(root.take(), schedule::ready::Readiness::Ready));
                    tasks.poll(Owner(0, 0), turn.turn().app(), &mut driver);
                    assert_eq!(polls.get(), schedule::LIMIT);
                    assert!(tasks.has_work_for(Owner(0, 0)));
                }
                {
                    let turn = control.begin();
                    assert!(matches!(root.take(), schedule::ready::Readiness::Ready));
                    tasks.poll(Owner(0, 0), turn.turn().app(), &mut driver);
                    assert_eq!(polls.get(), TASKS);
                    assert!(!tasks.has_work_for(Owner(0, 0)));
                }
                assert!(matches!(root.take(), schedule::ready::Readiness::Idle));
            });
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}
