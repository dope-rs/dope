use dope_core::driver::settings;
use dope_test::harness::Executor;
use o3::depot::queue::resident;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::num;

use dope_core::driver::schedule::ready::{
    wake,
    wake::{fanout::Set, queue, table},
};
use dope_test::alloc::Tracker;

#[test]
fn registries_use_backing() {
    const CAPACITY: usize = 257;
    const LANE_COUNT: usize = 17;
    const LANES: num::NonZero<usize> = num::NonZero::<usize>::MIN.saturating_add(LANE_COUNT - 1);
    const ENTRIES: usize = CAPACITY * 16;
    const LANES_BYTES: usize = LANE_COUNT * 16;

    Executor((), settings::Config::default())
        .try_clean(|core, _: &mut (), _| {
            let driver = core.driver_ref();
            let (fanout, alloc) = Tracker::usage(|| Set::try_new(driver, CAPACITY));
            let fanout = fanout.expect("fanout registry");
            assert_eq!(alloc, (1, CAPACITY * 24));

            let (queued, alloc) =
                Tracker::usage(|| queue::Queue::<_>::try_new(driver, CAPACITY, LANES));
            let queued = queued.expect("queue registry");
            assert_eq!(alloc, (1, ENTRIES + LANES_BYTES));
            let (exact, alloc) = Tracker::usage(|| table::Table::try_new(driver, CAPACITY));
            let exact = exact.expect("table registry");
            assert_eq!(alloc, (1, ENTRIES));
            let (handoff, alloc) = Tracker::usage(|| {
                queue::Queue::<_, u64, usize>::try_new(
                    driver,
                    CAPACITY,
                    resident::Fixed::<LANE_COUNT>,
                )
            });
            let handoff = handoff.expect("handoff registry");
            assert_eq!(alloc, (1, ENTRIES + LANES_BYTES));
            assert!(!fanout.has_pending());
            assert!(!queued.has_waiters());
            assert!(matches!(
                queued.try_wake_one(LANE_COUNT - 1),
                Ok(wake::Once::Empty)
            ));
            assert!(matches!(
                queued.try_wake_one(LANE_COUNT),
                Err(bounds)
                    if bounds.index == LANE_COUNT
                        && bounds.capacity.get() as usize == LANE_COUNT
            ));
            assert!(!exact.has_waiters());
            assert!(handoff.is_empty::<{ LANE_COUNT - 1 }>());

            let (fixed, alloc) = Tracker::usage(|| {
                queue::Queue::<_, u64, usize>::try_new(driver, CAPACITY, resident::Fixed::<2>)
            });
            let fixed = (fixed).expect("fixed handoff registry must allocate");
            assert_eq!(alloc, (1, ENTRIES + 2 * 16));
            assert!(fixed.is_empty::<0>());
            assert!(fixed.is_empty::<1>());
        })
        .expect("native retirement");
}
