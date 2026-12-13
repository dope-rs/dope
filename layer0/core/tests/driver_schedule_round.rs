use dope_core::executor::root::Runner as _;
pub mod common;

use std::{cell::Cell, time::Duration};

use dope_core::{
    driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule, settings,
    },
    executor::session,
};
use dope_test::harness::Executor;

use common::wake::{Action, Ready, Seen, Storm};
use dope_test::setup::{
    profile,
    support::{Configure as _, Targets as _},
};

#[test]
fn ready_turn_contracts() {
    for (action, size, initial, expected) in [
        (Action::Coalesce, 2, 2, vec![0, 1]),
        (Action::Repeat, 1, 1, vec![0, 0]),
        (
            Action::Defer,
            schedule::LIMIT + 1,
            schedule::LIMIT,
            (0..=schedule::LIMIT).collect(),
        ),
        (Action::Unlink, 3, 3, vec![0, 2]),
        (
            Action::Storm(3 * schedule::LIMIT),
            schedule::LIMIT,
            schedule::LIMIT,
            (0..schedule::LIMIT)
                .cycle()
                .take(4 * schedule::LIMIT)
                .collect(),
        ),
        (
            Action::None,
            schedule::LIMIT + 1,
            schedule::LIMIT + 1,
            (0..=schedule::LIMIT).collect(),
        ),
        (
            Action::Defer,
            schedule::LIMIT + 3,
            schedule::LIMIT + 2,
            (0..schedule::LIMIT + 3).collect(),
        ),
    ] {
        let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
            .with_ready(size + 1)
            .expect("application and root slots");
        Executor((), config)
            .try_clean(|core, _: &mut (), _| {
                let driver = core.driver().driver_ref();
                let slots = (0..size)
                    .map(|index| {
                        let slot = SlotIndex::try_from(index).expect("slot index");
                        let target = driver.tuned_target::<KeyTag<0>>(slot).dispatch();
                        Some(driver.ready().make_slot(target).expect("ready slot"))
                    })
                    .collect::<Vec<_>>();
                for slot in &slots[..initial] {
                    slot.as_ref().expect("installed slot").activate();
                }
                let state = core.driver().state_token();
                let seen = state.bind(Vec::with_capacity(expected.len()));
                let count = Cell::new(0);

                let result = {
                    let slots = state.bind(slots);
                    session::PROPAGATE.run(
                        core,
                        Ready {
                            slots: &slots,
                            action,
                            seen: &seen,
                            count: &count,
                        },
                        (),
                        |app| {
                            let timeout = Duration::from_secs(5);
                            if let Action::Storm(until) = action {
                                let storm = Storm {
                                    count: &count,
                                    alarm: driver.timer().try_alarm().expect("poll timer"),
                                    next: schedule::LIMIT,
                                    until,
                                };
                                assert_eq!(app.run_turns(timeout, storm).expect("storm"), until);
                                assert!(driver.ready().has_ready(), "shutdown owes the last round");
                            } else {
                                let first = app
                                    .run_turns(timeout, Seen::new(&count, expected.len()))
                                    .expect("ready owner drive");
                                assert!((1..=schedule::LIMIT).contains(&first));
                                if matches!(action, Action::Defer) {
                                    assert!(first < expected.len(), "deferred readiness");
                                }
                            }
                        },
                    )
                };
                result.expect("ready owner retirement");
                assert!(
                    seen.into_inner()
                        .into_iter()
                        .map(|slot| slot.index().into_usize())
                        .eq(expected)
                );
                assert!(!driver.ready().has_ready());
            })
            .expect("native retirement");
    }
}

#[test]
fn refunds_stay_local() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>();
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, driver, schedule) = core.split();
            let mut active = schedule.begin();
            let (reactor, turn) = active.split();
            let app = turn.app().lease().expect("app lease");
            let maint = turn.maint().lease().expect("maintenance lease");
            let mut coord = turn.coord();
            for _ in 0..schedule::LIMIT {
                coord.take().expect("coordinator credit");
            }
            assert!(active.is_exhausted());
            let _commit = driver.commit(reactor).expect("empty reactor");
            assert!(!active.is_exhausted());
            drop(app);
            assert_eq!(turn.app().remaining(), schedule::LIMIT);
            assert_eq!(turn.maint().remaining(), schedule::LIMIT - 1);
            drop(maint);
            assert_eq!(turn.maint().remaining(), schedule::LIMIT);
            assert!(coord.take().is_err());
            assert!(active.is_exhausted());
            let next = schedule.begin();
            assert!(!next.is_exhausted());
            assert_eq!(next.turn().coord().remaining(), schedule::LIMIT);
        })
        .expect("native retirement");
}
