use dope_core::executor::root::Runner as _;
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{cell::Cell, time::Duration};

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::wake::Address,
    settings,
    settings::Schedule,
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;

use crate::common::wake::{Action, Ready, Seen};
use dope_core::executor::session;
use dope_test::setup::{
    profile,
    support::{Configure as _, Targets as _},
};

#[test]
fn drains_empty() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_files(settings::FileSlots::fixed::<0, 1>())
        .with_ready(0)
        .expect("zero slots");

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, context, control) = core.split();
            let site = context.driver_ref();
            let key = site.tuned_target::<KeyTag<0>>(SlotIndex::ZERO).dispatch();
            assert!(matches!(site.ready().make_slot(key), Err(error) if error.available() == 0));
            Tracker::no_alloc(|| {
                for _ in 0..4 {
                    let _turn = control.begin();
                    assert!(!site.ready().has_ready());
                }
            });
        })
        .expect("native retirement");
}

#[test]
fn distinguishes_drivers() {
    let config =
        settings::Config::for_profile::<profile::Minimal>().set_schedule(Schedule::fixed::<1, 0>());
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver().driver_ref();
            let slot = driver.ready().make_slot(driver.target()).expect("slot");
            let first = Address::from(slot.target());
            assert!(first == Address::from(slot.target()));
            Executor((), config)
                .try_clean(|core, _: &mut (), _| {
                    let driver = core.driver().driver_ref();
                    let slot = driver.ready().make_slot(driver.target()).expect("slot");
                    let second = Address::from(slot.target());
                    assert_eq!(first.key().slot(), second.key().slot());
                    assert_eq!(first.key().generation(), second.key().generation());
                    assert!(first != second);
                })
                .expect("inner retirement");
        })
        .expect("outer retirement");
}

#[test]
fn preserves_sparse_rounds() {
    let single = settings::FileSlots::fixed::<0, 1>();
    for (files, count) in [
        (single, 1),
        (single, 30),
        (single, 31),
        (single, 32),
        (single, 2046),
        (single, 2047),
        (single, 2048),
        (single, 131_072),
        (settings::FileSlots::fixed::<0, 33_024>(), 40_964),
    ] {
        let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
            .with_files(files)
            .with_ready(count + 1)
            .expect("ready and root capacity");
        Executor((), config)
            .try_clean(|core, _: &mut (), _| {
                let site = core.driver().driver_ref();
                let slots = (0..count)
                    .map(|index| {
                        let slot = SlotIndex::try_from(index).expect("route slot");
                        let target = site.tuned_target::<KeyTag<0>>(slot).dispatch();
                        Some(site.ready().make_slot(target).expect("ready slot"))
                    })
                    .collect::<Vec<_>>();
                let mut indices = [0, 30, 31, 2046, 2047, 65_535, 65_536, count - 1]
                    .into_iter()
                    .filter(|index| *index < count)
                    .collect::<Vec<_>>();
                indices.sort_unstable();
                indices.dedup();
                let expected = indices.len() + 1;
                let state = core.driver().state_token();
                let seen = state.bind(Vec::with_capacity(expected));
                let count = Cell::new(0);

                let result = {
                    let slots = state.bind(slots);
                    session::PROPAGATE.run(
                        core,
                        Ready {
                            slots: &slots,
                            action: Action::Repeat,
                            seen: &seen,
                            count: &count,
                        },
                        (),
                        |app| {
                            let owner = app.inspect().slots;
                            let active = app.state_token().borrow(owner);
                            for &index in &indices {
                                let slot = active[index].as_ref().expect("installed slot");
                                slot.activate();
                                slot.activate();
                            }
                            let (_, usage) = Tracker::usage(|| {
                                app.run_turns(Duration::from_secs(5), Seen::new(&count, expected))
                                    .expect("sparse ready traversal")
                            });
                            assert_eq!(usage, (0, 0));
                        },
                    )
                };
                result.expect("ready owner retirement");
                indices.push(0);
                assert!(
                    seen.into_inner()
                        .into_iter()
                        .map(|slot| slot.index().into_usize())
                        .eq(indices)
                );
                assert!(!site.ready().has_ready());
            })
            .expect("native retirement");
    }
}
