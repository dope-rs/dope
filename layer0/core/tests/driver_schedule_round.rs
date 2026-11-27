pub mod common;

use std::{cell::Cell, time::Duration};

use dope_core::{
    driver::{
        route::{Epoch, KeyTag, indices::SlotIndex},
        schedule, settings,
    },
    executor::session,
};
use dope_test::{
    reclaim::Events,
    scope::{Driver, Run},
};

use common::{
    driver::support::Configure as _,
    rt::{Runtime, finish},
    wake::{Action, Ready, Seen},
};

#[test]
fn ready_owner_retains_turn_contracts() {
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
        let config = Runtime::quic::<2, 8>()
            .config()
            .with_domains(settings::Domain::ONE)
            .with_ready(size + 1)
            .expect("application and root slots");
        let mut reports = Events(Vec::new());
        Driver::new(config).run(
            (),
            Run::new(|_, mut session| {
                let driver = session.driver().driver_ref();
                let slots = (0..size)
                    .map(|index| {
                        let target = driver
                            .targets::<KeyTag<0>>()
                            .bind(
                                SlotIndex::try_from(index).expect("slot index"),
                                Epoch::INITIAL,
                            )
                            .dispatch();
                        Some(driver.ready().make_slot(target).expect("ready slot"))
                    })
                    .collect::<Vec<_>>();
                for slot in &slots[..initial] {
                    slot.as_ref().expect("installed slot").activate();
                }
                let mut seen = Vec::with_capacity(expected.len());
                let count = Cell::new(0);
                let mut completion = session::Completion::new();
                let first = session
                    .with_app(
                        &mut completion,
                        Ready {
                            slots,
                            action,
                            seen: &mut seen,
                            count: &count,
                        },
                        |mut app| {
                            app.drive_for(
                                Duration::from_secs(5),
                                Seen {
                                    count: &count,
                                    expected: expected.len(),
                                    first: None,
                                },
                            )
                            .expect("ready owner drive")
                        },
                    )
                    .expect("ready owner retirement");
                assert_eq!(
                    seen,
                    expected
                        .iter()
                        .map(|&index| SlotIndex::try_from(index).expect("expected slot"))
                        .collect::<Vec<_>>()
                );
                assert!(first > 0 && first <= schedule::LIMIT);
                if matches!(action, Action::Defer) {
                    assert!(
                        first < expected.len(),
                        "bounded first turn retains deferred readiness"
                    );
                }
                assert!(!driver.ready().has_ready());
            }),
            &mut reports,
            finish,
        );
        let reports = reports.0;
        assert!(
            reports.is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    }
}
