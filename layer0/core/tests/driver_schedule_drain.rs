use dope_core::driver::settings;
use dope_test::harness::Executor;
use std::pin;

use dope_core::driver::schedule::{
    self, app,
    ready::{
        task,
        task::{raw, topology},
    },
};

use crate::common::{
    contract::reclaim::Reported,
    driver::{support::Targets as _, task::Index},
    rt::profile,
};

pub mod common;

#[test]
fn drain_carries_admission() {
    let mut reported = Reported(false);
    Executor(
        (),
        settings::Config::for_profile::<profile::Datagram<2, 8>>(),
    )
    .try_run(&mut reported, |core, _: &mut (), _| {
        let driver = core.driver().driver_ref();
        let slot = driver
            .ready()
            .make_slot(driver.target())
            .expect("root slot");
        let parent = task::Parent::from(slot.target());
        let ready = pin::pin!(topology::Slot::new());
        // SAFETY: the admitted parent and pinned topology remain live until binding drop.
        let binding = unsafe {
            raw::Root::bind(
                parent.try_admit().expect("task slot"),
                ready.try_attach(parent, Index(0)).expect("topology"),
            )
        };
        binding.poll().1.wake();
        let (_, _, schedule) = core.split();
        {
            let turn = schedule.begin();
            let work = turn.turn().app();
            let mut drain = ready.drain().expect("ready drain");
            let _permit = match drain.next(work) {
                app::Next::Item(_, permit) => Some(permit),
                _ => None,
            }
            .expect("admission");
            assert_eq!(work.remaining(), schedule::LIMIT - 1);
            assert!(matches!(drain.next(work), app::Next::Empty));
            assert_eq!(work.remaining(), schedule::LIMIT - 1);
            drop(drain);
            binding.poll().1.wake();
            while work.permit().is_some() {}
            let mut drain = ready.drain().expect("next drain");
            assert!(matches!(drain.next(work), app::Next::Exhausted(_)));
            assert!(drain.peek().is_some());
        }
        {
            let turn = schedule.begin();
            let mut drain = ready.drain().expect("retained candidate");
            let _permit = match drain.next(turn.turn().app()) {
                app::Next::Item(_, permit) => Some(permit),
                _ => None,
            }
            .expect("retained admission");
        }
    })
    .expect("native retirement");
    assert!(!reported.0);
}

#[test]
fn stream_root_wakes_once() {
    use common::wake::{Action, Ready};
    use dope_core::{
        driver::{
            route::{KeyTag, indices::SlotIndex},
            schedule::ready::wake::stream::{Lease, Range},
            settings::{claim, demands::slots::Slots, errors},
        },
        executor::session::PROPAGATE,
    };
    use o3::base::num::Epoch;
    use std::{cell::Cell, time::Duration};

    let first = claim::Needs::new()
        .include(
            claim::Claim::new(settings::Routes::singleton::<KeyTag<0>>())
                .streams(Slots::fixed::<1>()),
        )
        .expect("first listener");
    let config = first
        .resolve::<profile::Datagram<2, 8>>()
        .expect("stream layout");
    assert!(matches!(
        first.apply_to(config),
        Err(errors::Claim::DuplicateRoute(id)) if id == dope_core::driver::route::Id::fixed::<0>()
    ));
    let config = claim::Needs::new()
        .include(
            claim::Claim::new(settings::Routes::singleton::<KeyTag<1>>())
                .streams(Slots::fixed::<1>()),
        )
        .expect("second listener")
        .apply_to(config)
        .expect("stream layout");
    let config = config.set_schedule(settings::Schedule::new(
        Slots::fixed::<4>(),
        config.schedule().timers(),
    ));
    let mut reported = Reported(false);
    Executor((), config)
        .try_run(&mut reported, |core, _: &mut (), _| {
            let driver = core.driver().driver_ref();
            let span = Range::<KeyTag<0>>::get(driver).expect("stream range");
            let other = Range::<KeyTag<1>>::get(driver).expect("second stream range");
            let other = Lease::try_new(
                other,
                driver
                    .targets::<KeyTag<1>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL)
                    .dispatch(),
            )
            .expect("second stream");
            let route = driver.targets::<KeyTag<0>>();
            let op = route.bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let mut lease = Lease::try_new(span, op).expect("stream");
            let full = [(); 4].map(|()| driver.ready().make_slot(op).expect("ready slot"));
            assert!(driver.ready().make_slot(op).is_err());
            let root = lease.try_root().expect("task root");
            drop(full);
            assert!(lease.try_root().is_ok_and(|same| same == root));
            let parent = task::Parent::from(root);
            let ready = pin::pin!(topology::Slot::new());
            // SAFETY: the stream lease and pinned topology own this child's admitted binding.
            let binding = unsafe {
                raw::Root::bind(
                    parent.try_admit().expect("task"),
                    ready.try_attach(parent, Index(0)).expect("topology"),
                )
            };
            lease.target().wake().expect("stream wake");
            binding.poll().1.wake();
            assert_eq!(
                ready
                    .drain()
                    .and_then(|mut drain| drain.pop())
                    .map(|wake| wake.local()),
                Some(Index(0))
            );

            let mut seen = Vec::new();
            let count = Cell::new(0);
            PROPAGATE
                .run(
                    core,
                    Ready {
                        slots: Vec::new(),
                        action: Action::None,
                        seen: &mut seen,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.turn(Duration::from_millis(1)).expect("wake dispatch");
                    },
                )
                .expect("session");
            assert_eq!(seen, [SlotIndex::ZERO]);

            drop(lease);
            let epoch = Epoch::INITIAL.checked_add(1 << 32).expect("new epoch");
            let op = route.bind(SlotIndex::ZERO, epoch).dispatch();
            let mut lease = Lease::try_new(span, op).expect("reused stream");
            let next = lease.try_root().expect("reused root");
            assert!(driver.ready().try_activate(root.key()).is_err());
            binding.poll().1.wake();
            assert!(!driver.ready().has_ready());
            next.wake();
            assert!(driver.ready().has_ready());
            drop(binding);
            drop(lease);
            drop(other);
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
    assert!(!reported.0);
}
