use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::{
        self,
        ready::{Readiness, wake::store},
    },
    settings,
};
use dope_test::{alloc::Tracker, harness::Executor, setup::support::Targets as _};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn reuses_ready_pool() {
    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver().driver_ref();
            let target = driver.tuned_target::<KeyTag<0>>(SlotIndex::ZERO).dispatch();
            let pool = driver.ready();
            Tracker::no_alloc(|| {
                for index in 0..4 * schedule::LIMIT {
                    let slot = pool.make_slot(target).expect("recycled ready slot");
                    slot.activate();
                    assert!(matches!(slot.take(), Readiness::Ready), "iteration {index}");
                }

                let stale = pool.make_slot(target).expect("first slot").target().key();
                let next = pool.make_slot(target).expect("reused slot");
                stale.wake(driver);
                assert!(matches!(next.take(), Readiness::Idle));
                next.target().key().wake(driver);
                assert!(matches!(next.take(), Readiness::Ready));

                let wakes = store::Store::new(driver);
                let entry = store::Entry::empty();
                wakes.set(&entry, next.target().into());
                wakes.wake(&entry);
                assert!(matches!(next.take(), Readiness::Ready));
                wakes.wake_once(&entry);
                assert!(matches!(next.take(), Readiness::Ready));
                wakes.wake_once(&entry);
                assert!(matches!(next.take(), Readiness::Idle));
            });
        })
        .expect("native retirement");
}
