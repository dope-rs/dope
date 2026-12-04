use dope_core::driver::schedule::ready::task::{pool, topology};
use dope_core::executor::Build as _;
use dope_test::reclaim::Events;

use crate::common::driver::support::{Configure as _, Targets as _};

pub mod common;

use dope_core::driver::{
    schedule::ready::{Readiness, task},
    settings,
};

use crate::common::{driver::task::Index, rt::profile};

#[test]
fn wake_ceiling() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(task::MAX_WAKE_HOPS * 2 + 1)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = task::Parent::from(slot.target());
            let mut parent = root;
            let mut nodes = Vec::with_capacity(task::MAX_WAKE_HOPS);
            let mut sets = Vec::with_capacity(task::MAX_WAKE_HOPS);

            for _ in 0..task::MAX_WAKE_HOPS {
                let ready = Box::pin(topology::Slot::new());
                let admit = (parent.try_admit()).expect("child within ceiling");
                // SAFETY: each edge belongs to the admitted parent, and its endpoint
                // remains pinned until reverse-order root release below.
                let binding = unsafe {
                    task::raw::Root::bind(
                        admit,
                        ready
                            .try_attach(parent, Index(0))
                            .expect("task topology fixture"),
                    )
                };
                parent = binding.poll().1;
                nodes.push(binding);
                sets.push(ready);
            }

            assert!(matches!(
                parent.try_admit(),
                Err(task::Error::WakeHopCeiling {
                    minimum: task::MAX_WAKE_HOPS,
                    maximum, }) if maximum == task::MAX_WAKE_HOPS - 1
            ));

            parent.wake();
            assert!(matches!(slot.take(), Readiness::Ready));
            assert!(!dref.ready().has_ready());
            assert!(sets.iter().all(|ready| ready.pop() == Some(Index(0))));

            while nodes.pop().is_some() {
                parent.wake();
            }
            assert!(sets.iter().all(|ready| ready.is_empty()));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
#[test]
fn stale_wake() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(65_536 + 4)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = task::Parent::from(slot.target());

            let _held = pool::Pool::<(), 65_536>::try_new(root).expect("reserved prefix");
            let stale = {
                let ready = Box::pin(topology::Slot::new());
                let admit = (root.try_admit()).expect("first task slot");
                // SAFETY: the matching endpoint stays pinned through root release.
                let binding = unsafe {
                    task::raw::Root::bind(
                        admit,
                        ready
                            .try_attach(root, Index(0))
                            .expect("task topology fixture"),
                    )
                };
                binding.poll().1
            };

            let set = Box::pin(topology::Slot::new());
            let bindings = [Index(0), Index(1)].map(|index| {
                let admit = root.try_admit().expect("generation-reused task slot");
                // SAFETY: the matching endpoint stays pinned through root release.
                unsafe {
                    task::raw::Root::bind(
                        admit,
                        set.try_attach(root, index).expect("task topology fixture"),
                    )
                }
            });

            stale.wake();
            assert!(matches!(slot.take(), Readiness::Idle));
            assert!(!dref.ready().has_ready());
            assert!(set.is_empty());

            for binding in &bindings {
                binding.poll().1.wake();
            }
            assert!(matches!(slot.take(), Readiness::Ready));
            assert!(!dref.ready().has_ready());
            assert_eq!(set.pop(), Some(Index(0)));
            assert_eq!(set.pop(), Some(Index(1)));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn drop_reclaims() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(3)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = task::Parent::from(slot.target());
            {
                let binding = {
                    let ready = Box::pin(topology::Slot::new());
                    let admit = (root.try_admit()).expect("task slot");
                    // SAFETY: the admitted root and edge belong to this driver. Dropping
                    // the endpoint defers reclamation until the root binding is released.
                    unsafe {
                        task::raw::Root::bind(
                            admit,
                            ready
                                .try_attach(root, Index(0))
                                .expect("task topology fixture"),
                        )
                    }
                };
                assert!(binding.poll().1.belongs_to(dref));
            }

            let targets = [dref.target(), dref.target()];
            let slots = (targets
                .iter()
                .copied()
                .map(|target| dref.ready().make_slot(target))
                .collect::<Result<Vec<_>, _>>()
                .map(Vec::into_boxed_slice))
            .expect("task and deferred topology slots reclaimed");
            assert_eq!(slots.len(), targets.len());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}

#[test]
fn unbind_promotes() {
    let config = (settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_domains(settings::Domain::ONE))
    .with_ready(3)
    .expect("ready capacity");

    let mut reports = Events(Vec::new());
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let dref = core.driver().driver_ref();
            let expected = dref.target();
            let slot = (dref.ready().make_slot(expected)).expect("root ready slot");
            let root = task::Parent::from(slot.target());
            let ready = Box::pin(topology::Slot::new());
            let admit = (root.try_admit()).expect("task slot");
            {
                // SAFETY: the matching endpoint remains pinned through root release.
                let binding = unsafe {
                    task::raw::Root::bind(
                        admit,
                        ready
                            .try_attach(root, Index(0))
                            .expect("task topology fixture"),
                    )
                };
                let wake = binding.poll().1;

                wake.wake();
                let mut drain = ready.drain().expect("ready drain");
                assert!(ready.drain().is_none());
                drop(binding);
                assert!(drain.peek().is_none());
                assert!(drain.pop().is_none());
            }
            assert!(ready.is_empty());

            assert!(matches!(slot.take(), Readiness::Ready));
            assert!(!dref.ready().has_ready());
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
