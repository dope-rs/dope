pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use o3::base::num::Epoch;
use std::{cell::Cell, time::Duration};

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    settings,
    settings::demands::Schedule,
};
use dope_test::{
    alloc::Tracker,
    reclaim::Events,
    scope::{Driver, Run},
};
use settings::demands::slots;

use crate::common::{
    rt::{Runtime, finish},
    wake::{Action, Ready, Seen},
};
use dope_core::executor::session;

#[test]
fn drains_empty() {
    let config = Runtime::quic::<2, 8>()
        .config()
        .with_domains(settings::Domain::ONE)
        .with_files(settings::FileSlots::fixed::<0, 1>());
    let config = config.set_schedule(settings::Schedule::fixed::<0, 0>().resolve(Schedule::new(
        slots::Slots::ZERO,
        config.schedule().timers(),
    )));

    Runtime { config }.run(|scope| {
        let (_, context, mut control) = scope.split();
        let site = context.driver_ref();
        let key = site
            .targets::<KeyTag<0>>()
            .bind(SlotIndex::ZERO, Epoch::INITIAL)
            .dispatch();
        assert!(matches!(site.ready().make_slot(key), Err(error) if error.available() == 0));
        let ((), usage) = Tracker::usage(|| {
            for _ in 0..4 {
                let _turn = control.begin();
                assert!(!site.ready().has_ready());
            }
        });
        assert_eq!(usage, (0, 0));
    });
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
        let capacity = slots::Slots::try_from(count + 1).expect("ready and root capacity");
        let config = Runtime::quic::<2, 8>()
            .config()
            .with_domains(settings::Domain::ONE)
            .with_files(files);
        let config = config.set_schedule(
            settings::Schedule::fixed::<0, 0>()
                .resolve(Schedule::new(capacity, config.schedule().timers())),
        );
        let mut reports = Events(Vec::new());
        Driver::new(config).run(
            (),
            Run::new(|_, mut session| {
                let site = session.driver().driver_ref();
                let slots = (0..count)
                    .map(|index| {
                        let target = site
                            .targets::<KeyTag<0>>()
                            .bind(
                                SlotIndex::try_from(index).expect("route slot"),
                                Epoch::INITIAL,
                            )
                            .dispatch();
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
                let mut seen = Vec::with_capacity(expected);
                let count = Cell::new(0);
                let mut place = session::Completion::new();
                session
                    .with_app(
                        &mut place,
                        Ready {
                            slots,
                            action: Action::Repeat,
                            seen: &mut seen,
                            count: &count,
                        },
                        |mut app| {
                            for &index in &indices {
                                let owner = app.inspect();
                                let slot = owner.slots[index].as_ref().expect("installed slot");
                                slot.activate();
                                slot.activate();
                            }
                            let (_, usage) = Tracker::usage(|| {
                                app.drive_on(
                                    Duration::from_secs(5),
                                    Seen {
                                        count: &count,
                                        expected,
                                        first: None,
                                    },
                                )
                                .expect("sparse ready traversal")
                            });
                            assert_eq!(usage, (0, 0));
                        },
                    )
                    .expect("ready owner retirement");
                indices.push(0);
                assert_eq!(
                    seen,
                    indices
                        .into_iter()
                        .map(|index| SlotIndex::try_from(index).expect("expected slot"))
                        .collect::<Vec<_>>()
                );
                assert!(!site.ready().has_ready());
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
