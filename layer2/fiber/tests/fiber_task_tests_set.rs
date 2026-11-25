use std::{cell::Cell, num::NonZeroU32, rc::Rc};

use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule::ready::task::owner,
};
use dope_fiber::{
    abi::Ready,
    context::wake::RootWaker,
    task::storage::{scope::Brand, set::{Tasks, insert}},
};

pub mod common;
use common::{ runtime,
    schedule::tasks::fixtures::{
        Domain, StateProbe, WakeProbe,
        set::{Dropped, Owner},
    },
};

#[test]
fn completion_retains_slot_until_id_consumption() {
    let mut reports = Vec::new();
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
                .expect("parent");
            let parent = RootWaker::from(root.target());
            let polls = Rc::new(Cell::new(0));
            let ready = Rc::new(Cell::new(false));
            Brand::with(|brand| {
                let mut storage = std::pin::pin!(Tasks::<'_, StateProbe, (), Domain>::try_owned(
                    brand,
                    NonZeroU32::MIN,
                    owner::Capacity::new(NonZeroU32::MIN),
                ).expect("tasks"));
                let mut tasks = storage.as_mut().scope();
                let fiber = || StateProbe {
                    polls: Rc::clone(&polls),
                    ready: Rc::clone(&ready),
                    output: 7,
                };
                let id = tasks
                    .try_insert(fiber(), (), parent, Owner(0, 0))
                    .expect("insert");
                tasks.poll_with(
                    Owner(0, 0),
                    turn.turn().app(),
                    &mut driver,
                    |_, _, state| {
                        assert!(state.is_pending());
                    },
                );
                let id = tasks.take(id).err().expect("same pending id");
                ready.set(true);
                tasks.try_wake(&id).expect("wake");
                tasks.poll_with(
                    Owner(0, 0),
                    turn.turn().app(),
                    &mut driver,
                    |_, _, state| {
                        assert!(state.is_ready());
                    },
                );
                assert_eq!(polls.get(), 2);
                assert!(matches!(
                    tasks.try_insert(fiber(), (), parent, Owner(0, 0)),
                    Err(insert::Error::Full)
                ));
                assert_eq!(tasks.take(id).ok(), Some(7));
                let reused = tasks
                    .try_insert(fiber(), (), parent, Owner(0, 1))
                    .expect("recycled slot");
                tasks.discard(reused);
            });
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}

#[test]
fn live_done_and_forgotten_ids_drop_once() {
    let mut reports = Vec::new();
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
                .expect("parent");
            let parent = RootWaker::from(root.target());
            let drops = Cell::new(0);
            Brand::with(|brand| {
                let mut storage = std::pin::pin!(Tasks::<'_, Ready<Dropped<'_>>, (), Domain>::try_owned(
                    brand,
                    NonZeroU32::new(2).expect("capacity"),
                    owner::Capacity::new(NonZeroU32::MIN),
                ).expect("tasks"));
                let mut tasks = storage.as_mut().scope();
                let live = tasks
                    .try_insert(Ready::new(Dropped(&drops)), (), parent, Owner(0, 0))
                    .expect("live");
                tasks.discard(live);
                assert_eq!(drops.get(), 1);
                let done = tasks
                    .try_insert(Ready::new(Dropped(&drops)), (), parent, Owner(0, 0))
                    .expect("done");
                let forgotten = tasks
                    .try_insert(Ready::new(Dropped(&drops)), (), parent, Owner(0, 0))
                    .expect("forgotten output");
                tasks.poll_with(Owner(0, 0), turn.turn().app(), &mut driver, |_, _, _| {});
                assert_eq!(drops.get(), 1);
                tasks.discard(done);
                assert_eq!(drops.get(), 2);
                drop(forgotten);
                let live = tasks
                    .try_insert(Ready::new(Dropped(&drops)), (), parent, Owner(0, 0))
                    .expect("forgotten live");
                drop(live);
            });
            assert_eq!(drops.get(), 4);
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}

#[test]
fn recycled_slot_ignores_old_native_wake() {
    let mut reports = Vec::new();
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
                .expect("parent");
            let parent = RootWaker::from(root.target());
            let saved = Rc::new(Cell::new(None));
            let polls = Rc::new(Cell::new(0));
            Brand::with(|brand| {
                let mut storage = std::pin::pin!(Tasks::<'_, WakeProbe<'_>, (), Domain>::try_owned(
                    brand,
                    NonZeroU32::MIN,
                    owner::Capacity::new(NonZeroU32::MIN),
                ).expect("tasks"));
                let mut tasks = storage.as_mut().scope();
                let fiber = || WakeProbe {
                    polls: Rc::clone(&polls),
                    wake: Rc::clone(&saved),
                };
                let first = tasks
                    .try_insert(fiber(), (), parent, Owner(0, 0))
                    .expect("first");
                tasks.poll_with(Owner(0, 0), turn.turn().app(), &mut driver, |_, _, _| {});
                let stale = saved.take().expect("saved wake");
                tasks.discard(first);
                let second = tasks
                    .try_insert(fiber(), (), parent, Owner(0, 1))
                    .expect("second");
                tasks.poll_with(Owner(0, 1), turn.turn().app(), &mut driver, |_, _, _| {});
                assert_eq!(polls.get(), 2);
                stale.wake();
                tasks.poll_with(Owner(0, 1), turn.turn().app(), &mut driver, |_, _, _| {});
                assert_eq!(polls.get(), 2);
                tasks.discard(second);
            });
        },
        |event| reports.push(event),
        runtime::check_scope,
    );
    runtime::check_reports(&reports);
}
