use dope_core::driver::schedule::ready::task::pool;
use dope_test::harness::Executor;
use dope_test::reclaim::Events;

use crate::common::driver::support::{Configure as _, Targets as _};

pub mod common;

use std::num;

use dope_core::driver::{schedule::ready::task, settings};

use crate::common::rt::profile;

#[test]
fn drop_releases() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(2)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    Executor((), config).run(
        &mut reports,
        |core| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = task::Parent::from(slot.target());

            {
                let admit = (root.try_admit()).expect("task slot");
                assert!(matches!(
                    root.try_admit(),
                    Err(task::Error::Capacity {
                        requested: num::NonZero::<usize>::MIN,
                        available: 0
                    })
                ));
                drop(admit);
            }
            assert!(root.try_admit().is_ok(), "released task slot");
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn domain_atomic() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(65_536 + 3)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    Executor((), config).run(
        &mut reports,
        |core| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = task::Parent::from(slot.target());

            let _held = pool::Pool::<65_536>::try_new(root).expect("reserved prefix");
            assert!(matches!(
                pool::Pool::<3>::try_rooted(root),
                Err(task::Error::Capacity {
                    requested,
                    available: 2, }) if requested == num::NonZero::<usize>::MIN.saturating_add(2)
            ));

            {
                let domain =
                    (pool::Pool::<2>::try_rooted(root)).expect("atomic failure preserved capacity");
                assert!(matches!(
                    root.try_admit(),
                    Err(task::Error::Capacity {
                        requested: num::NonZero::<usize>::MIN,
                        available: 0
                    })
                ));
                drop(domain);
            }

            let first = (root.try_admit()).expect("first returned slot");
            let second = (root.try_admit()).expect("second returned slot");
            assert!(matches!(
                root.try_admit(),
                Err(task::Error::Capacity {
                    requested: num::NonZero::<usize>::MIN,
                    available: 0
                })
            ));
            drop((first, second));

            let pool =
                pool::Pool::<2>::try_new(root).expect("returned chain can be reserved again");
            let root = pool::Root::try_new(root).expect("same live root");
            for _ in 0..2 {
                let first = pool.try_admit(root).expect("chain head");
                let last = pool.try_admit(root).expect("chain tail");
                assert!(matches!(
                    pool.try_admit(root),
                    Err(task::Error::Capacity { available: 0, .. })
                ));
                drop((first, last));
            }
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn domain_reclaims() {
    use core::{cell::Cell, pin::pin, task::Poll};
    use dope_core::executor::task::{
        PollFn, Ready, Task, batch,
        context::{Context, PollResult},
    };

    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(3)
    .expect("ready capacity");
    let mut reports = Events(Vec::new());
    Executor((), config).run(
        &mut reports,
        |core| {
            let (_, context, control) = core.split();
            let turn = control.begin();
            let driver = context.context();
            let dref = driver.driver_ref();
            let slot = dref
                .ready()
                .make_slot(dref.target())
                .expect("root ready slot");
            let target = slot.target();
            let parent = task::Parent::from(target);
            let mut cx = Context::new(target, turn.turn().app(), driver);
            let mut pool = batch::Pool::<1>::try_new(target.into()).expect("one task credit");
            let wake = Cell::new(None);
            {
                let child = PollFn::new(|cx| {
                    let waker = cx.completion();
                    waker.wake();
                    wake.set(Some(waker));
                    Poll::<()>::Pending
                });
                let mut pending = pin!(Task::new(batch::Join::from_array(&mut pool, [child])));
                assert!(matches!(
                    cx.try_poll(pending.as_mut()),
                    PollResult::Polled(Poll::Pending)
                ));
                assert!(matches!(
                    slot.take(),
                    dope_core::driver::schedule::ready::Readiness::Ready
                ));
            }
            wake.take().expect("cancelled wake").wake();
            assert!(matches!(
                slot.take(),
                dope_core::driver::schedule::ready::Readiness::Idle
            ));
            assert!(matches!(
                parent.try_admit(),
                Err(task::Error::Capacity { available: 0, .. })
            ));
            {
                let mut next = pin!(Task::new(batch::Join::from_array(
                    &mut pool,
                    [Ready::new(7)]
                )));
                let PollResult::Polled(Poll::Ready(Ok(outputs))) = cx.try_poll(next.as_mut())
                else {
                    panic!("reclaimed credit");
                };
                assert!(outputs.eq([7]));
            }
            drop(pool);
            assert!(parent.try_admit().is_ok());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn domains_interleave() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(4)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    Executor((), config).run(
        &mut reports,
        |core| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = task::Parent::from(slot.target());
            let first = (pool::Pool::<1>::try_rooted(root)).expect("first domain");
            let second = (pool::Pool::<1>::try_rooted(root)).expect("second domain");
            {
                let global = (root.try_admit()).expect("one global credit remains");
                assert!(matches!(
                    root.try_admit(),
                    Err(task::Error::Capacity {
                        requested: num::NonZero::<usize>::MIN,
                        available: 0
                    })
                ));
                drop(global);
            }
            {
                let restored = (root.try_admit())
                    .expect("released global admission restores only its own credit");
                assert!(matches!(
                    root.try_admit(),
                    Err(task::Error::Capacity {
                        requested: num::NonZero::<usize>::MIN,
                        available: 0
                    })
                ));
                drop(restored);
            }
            drop(first);
            assert!(root.try_admit().is_ok(), "first domain returned one credit");
            drop(second);
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
