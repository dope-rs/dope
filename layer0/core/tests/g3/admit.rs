use crate::common::driver::FIRST;
use dope_core::driver::{
    schedule::ready::node::{self, pool, topology},
    settings,
};
use dope_test::{
    harness::Executor,
    setup::{
        profile,
        support::{Configure as _, Targets as _},
    },
};
use std::num::NonZero;


const FULL: node::Error = node::Error::Capacity {
    requested: NonZero::<usize>::MIN,
    available: 0,
};

#[test]
fn admission() {
    const PREFIX: usize = 65_536;
    for capacity in [2, 4, PREFIX + 3] {
        let config = settings::Config::for_profile::<profile::Datagram<2, 8>>()
            .with_ready(capacity)
            .expect("ready capacity");
        Executor((), config)
            .try_clean(|core, _: &mut (), _| {
                let driver = core.driver_ref();
                let slot = driver
                    .ready()
                    .make_slot(driver.target())
                    .expect("root slot");
                let root = node::Parent::from(slot.target());
                if capacity == 2 {
                    let admit = root.try_admit().expect("node slot");
                    assert_eq!(root.try_admit().err(), Some(FULL));
                    drop(admit);
                    let admit = root.try_admit().expect("released node slot");
                    let ready = topology::Slot::new();
                    assert_eq!(admit.try_bind(&ready, FIRST).err(), Some(FULL));
                    assert!(
                        root.try_admit().is_ok(),
                        "refused binding returned its slot"
                    );
                    return;
                }
                if capacity == 4 {
                    let [first, _second] = [(); 2].map(|()| {
                        pool::Chain::try_take(root, NonZero::<usize>::MIN).expect("domain")
                    });
                    for _ in 0..2 {
                        let _global = root.try_admit().expect("one global credit");
                        assert_eq!(root.try_admit().err(), Some(FULL));
                    }
                    drop(first);
                    assert!(root.try_admit().is_ok(), "first domain returned one credit");
                    return;
                }
                let _held = pool::Chain::try_take(root, NonZero::new(PREFIX).expect("prefix"))
                    .expect("reserved prefix");
                let two = NonZero::<usize>::MIN.saturating_add(1);
                let three = two.saturating_add(1);
                assert_eq!(
                    pool::Chain::try_take(root, three).err(),
                    Some(node::Error::Capacity {
                        requested: three,
                        available: 2,
                    })
                );
                let domain = pool::Chain::try_take(root, two).expect("capacity preserved");
                assert_eq!(root.try_admit().err(), Some(FULL));
                drop(domain);
                let pair = [(); 2].map(|()| root.try_admit().expect("returned slot"));
                assert_eq!(root.try_admit().err(), Some(FULL));
                drop(pair);
                let pool = pool::Chain::try_take(root, two).expect("returned chain");
                let root = pool::Root::try_new(root).expect("same live root");
                for _ in 0..2 {
                    let _pair = [(); 2].map(|()| pool.try_admit(root).expect("chain slot"));
                    assert_eq!(pool.try_admit(root).err(), Some(FULL));
                }
            })
            .expect("native retirement");
    }
}
