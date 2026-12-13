use dope_core::driver::settings;
pub mod common;

use common::wake::Ready;
use dope_core::driver::schedule::ready::{
    Readiness,
    wake::{Drain, fanout},
};

use dope_test::harness::Executor;

#[test]
fn reuse_is_bounded() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let (_, life, schedule) = core.split();
            let turn = schedule.begin();
            let driver = life.driver_ref();
            let [(slot_a, a), (slot_b, b)] =
                [0, 1].map(|i| Ready::try_slot(driver, i).expect("ready slot"));
            let registry = fanout::Set::try_new(driver, 2).expect("fanout registry");
            let [mut first, mut second, mut overflow] = [const { fanout::Registration::new() }; 3];
            let work = turn.turn().app();
            registry.try_register(&mut first, &a).expect("first");
            registry.try_register(&mut second, &b).expect("second");
            assert!(registry.drain_one(work) == Drain::Empty);

            registry.publish();
            assert!((registry.drain_one(work)) == (Drain::Woke));
            second.clear();
            assert!((registry.drain_one(work)) == (Drain::Empty));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Idle));
            assert!(!driver.ready().has_ready());

            registry.try_register(&mut first, &a).expect("rearm");
            registry.try_register(&mut overflow, &b).expect("reuse");
            registry.publish();
            assert!((registry.drain_one(work)) == (Drain::Woke));
            assert!((registry.drain_one(work)) == (Drain::Woke));
            assert!((registry.drain_one(work)) == (Drain::Empty));

            assert!(matches!(slot_a.take(), Readiness::Ready));
            assert!(matches!(slot_b.take(), Readiness::Ready));
            assert!(!driver.ready().has_ready());
        })
        .expect("native retirement");
}
