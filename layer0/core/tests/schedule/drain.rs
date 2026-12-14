use dope_core::driver::settings;
use dope_test::harness::Executor;

use dope_core::driver::schedule::{
    self, app,
    ready::node::{self, topology},
};

use crate::common::driver::FIRST;
use dope_test::setup::{profile, support::Targets as _};

#[test]
fn keeps_permit() {
    use dope_core::driver::schedule::ready::node::pool;
    use o3::mem::Lease;
    use std::num::NonZero;

    Executor((), crate::common::UDP_CFG)
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver().driver_ref();
            let slot = driver
                .ready()
                .make_slot(driver.target())
                .expect("root slot");
            let parent = node::Parent::from(slot.target());
            let root = pool::Root::try_new(parent).expect("live root");
            let pool = pool::Chain::try_take(parent, NonZero::<usize>::MIN).expect("one node");
            let ready = topology::Endpoint::try_new(parent).expect("endpoint");
            let child = pool.try_admit(root).expect("first").bind(&ready, FIRST);
            let wake = pool.target(&child);
            wake.wake();
            let (_, _, schedule) = core.split();
            {
                let turn = schedule.begin();
                let work = turn.turn().app();
                let mut drain = ready.drain().expect("ready drain");
                let app::Next::Item(_, _permit) = drain.next(work) else {
                    panic!("admission");
                };
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                assert!(matches!(drain.next(work), app::Next::Empty));
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                drop(drain);
                wake.wake();
                let _share = work.share::<{ schedule::LIMIT }>();
                assert!(work.permit().is_some());
                let mut drain = ready.drain().expect("next drain");
                assert!(matches!(drain.next(work), app::Next::Exhausted(_)));
            }
            {
                let turn = schedule.begin();
                let mut drain = ready.drain().expect("retained candidate");
                let app::Next::Item(_, _permit) = drain.next(turn.turn().app()) else {
                    panic!("retained admission");
                };
            }
            wake.wake();
            let mut drain = ready.drain().expect("ready drain");
            assert!(ready.drain().is_none());
            let full = || {
                assert!(matches!(
                    pool.try_admit(root),
                    Err(node::Error::Capacity { available: 0, .. })
                ));
            };
            full();
            let credit = Lease::new(&pool, ready.detach(child).expect("reusable child"));
            assert!(drain.pop().is_none());
            full();
            drop(credit);
            let next = pool
                .try_admit(root)
                .expect("restored child")
                .bind(&ready, FIRST);
            drop(Lease::new(
                &pool,
                ready.detach(next).expect("reusable child"),
            ));
            assert!(pool.try_admit(root).is_ok());
            assert!(ready.is_empty());
        })
        .expect("native retirement");
}

#[test]
fn wake_once() {
    use crate::common::wake::{Action, Ready};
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
            claim::Claim::new(settings::Routes::singleton::<KeyTag<254>>())
                .streams(Slots::fixed::<1>()),
        )
        .expect("second listener")
        .apply_to(config)
        .expect("stream layout");
    let config = config.set_schedule(settings::Schedule::new(
        Slots::fixed::<4>(),
        config.schedule().timers(),
    ));
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver().driver_ref();
            let span = Range::<KeyTag<0>>::get(driver).expect("stream range");
            let other = Range::<KeyTag<254>>::get(driver).expect("second stream range");
            let other = Lease::try_new(
                other,
                driver
                    .targets::<KeyTag<254>>()
                    .bind(SlotIndex::ZERO, Epoch::INITIAL),
            )
            .expect("second stream");
            let route = driver.targets::<KeyTag<0>>();
            let target = route.bind(SlotIndex::ZERO, Epoch::INITIAL);
            let mut lease = Lease::try_new(span, target).expect("stream");
            let op = target.dispatch();
            let full = [(); 4].map(|()| driver.ready().make_slot(op).expect("ready slot"));
            assert!(driver.ready().make_slot(op).is_err());
            let root = lease.try_root().expect("stream root");
            drop(full);
            assert!(lease.try_root().is_ok_and(|same| same == root));
            let parent = node::Parent::from(root);
            let ready = topology::Slot::new();
            let binding = parent
                .try_admit()
                .expect("node")
                .try_bind(&ready, FIRST)
                .expect("topology");
            root.wake();
            binding.poll().1.wake();
            assert_eq!(ready.pop(), Some(FIRST));

            let slots = core.driver().state_token().bind(Vec::new());
            let seen = core.driver().state_token().bind(Vec::new());
            let count = Cell::new(0);
            PROPAGATE
                .run(
                    core,
                    Ready {
                        slots: &slots,
                        action: Action::None,
                        seen: &seen,
                        count: &count,
                    },
                    (),
                    |app| {
                        app.turn(Duration::from_millis(1)).expect("wake dispatch");
                    },
                )
                .expect("session");
            assert_eq!(seen.into_inner(), [SlotIndex::ZERO]);

            drop(lease);
            let epoch = Epoch::INITIAL.checked_add(1 << 32).expect("new epoch");
            let target = route.bind(SlotIndex::ZERO, epoch);
            let mut lease = Lease::try_new(span, target).expect("reused stream");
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
}
