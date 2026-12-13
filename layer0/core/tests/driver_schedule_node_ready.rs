use dope_core::driver::schedule::ready::node::{pool, topology};
use dope_test::harness::Executor;

use dope_test::setup::{
    profile,
    support::{Configure as _, Targets as _},
};

pub mod common;

use dope_core::driver::{
    schedule::ready::{Readiness, node},
    settings,
};

use crate::common::driver::FIRST;
use o3::depot::queue::links::Index;

#[test]
fn wake_ceiling() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_ready(node::MAX_WAKE_HOPS * 2 + 1)
        .expect("ready capacity");

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = node::Parent::from(slot.target());
            let mut parent = root;
            let mut nodes = Vec::with_capacity(node::MAX_WAKE_HOPS);
            let mut sets = Vec::with_capacity(node::MAX_WAKE_HOPS);

            for _ in 0..node::MAX_WAKE_HOPS {
                let ready = topology::Slot::new();
                let admit = (parent.try_admit()).expect("child within ceiling");
                let binding = admit
                    .try_bind(&ready, FIRST)
                    .expect("task topology fixture");
                parent = binding.poll().1;
                nodes.push(binding);
                sets.push(ready);
            }

            assert!(matches!(
                parent.try_admit(),
                Err(node::Error::WakeHopCeiling {
                    minimum: node::MAX_WAKE_HOPS,
                    maximum, }) if maximum == node::MAX_WAKE_HOPS - 1
            ));

            parent.wake();
            assert!(matches!(slot.take(), Readiness::Ready));
            assert!(!dref.ready().has_ready());
            assert!(sets.iter().all(|ready| ready.pop() == Some(FIRST)));

            while nodes.pop().is_some() {
                parent.wake();
            }
            assert!(sets.iter().all(|ready| ready.is_empty()));
        })
        .expect("native retirement");
}
#[test]
fn stale_wake() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_ready(65_536 + 4)
        .expect("ready capacity");

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = node::Parent::from(slot.target());

            let _held = pool::Pool::<65_536>::try_new(root).expect("reserved prefix");
            let stale = {
                let ready = topology::Slot::new();
                let admit = (root.try_admit()).expect("first task slot");
                let binding = admit
                    .try_bind(&ready, FIRST)
                    .expect("task topology fixture");
                binding.poll().1
            };

            let set = topology::Slot::new();
            let second = Index::try_new(1).expect("second node");
            let bindings = [FIRST, second].map(|index| {
                let admit = root.try_admit().expect("generation-reused task slot");
                admit.try_bind(&set, index).expect("task topology fixture")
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
            assert_eq!(set.pop(), Some(FIRST));
            assert_eq!(set.pop(), Some(second));
        })
        .expect("native retirement");
}

#[test]
fn releases_topology() {
    let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
        .with_ready(3)
        .expect("ready capacity");

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let dref = core.driver().driver_ref();
            let slot = (dref.ready().make_slot(dref.target())).expect("root ready slot");
            let root = node::Parent::from(slot.target());
            {
                let binding = {
                    let ready = topology::Slot::new();
                    let admit = (root.try_admit()).expect("task slot");
                    admit
                        .try_bind(&ready, FIRST)
                        .expect("task topology fixture")
                };
                assert!(binding.poll().1.belongs_to(dref));
            }

            let pair = [(); 2].map(|_| {
                dref.ready()
                    .make_slot(dref.target())
                    .expect("reclaimed task and topology")
            });
            drop(pair);

            let ready = topology::Slot::new();
            let admit = (root.try_admit()).expect("task slot");
            {
                let binding = admit
                    .try_bind(&ready, FIRST)
                    .expect("task topology fixture");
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
        })
        .expect("native retirement");
}
