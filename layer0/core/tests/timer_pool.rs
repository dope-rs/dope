use dope_core::executor::Build as _;
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::wake::Waker,
    settings,
};
use dope_test::{alloc::Tracker, reclaim::Events};
use o3::base::num::Epoch;
use settings::demands::slots;

#[test]
fn reuses_slot_no_alloc() {
    let mut reports = Events(Vec::new());

    let config = settings::Config::default();
    let config = config.set_schedule(settings::Schedule::new(
        config.schedule().ready(),
        slots::Slots::fixed::<1>(),
    ));
    ().run(
        config,
        (),
        (),
        &mut reports,
        |_, _, core| {
            let (_, life, schedule) = core.split();
            let mut turn = schedule.begin();
            let driver = life.context();

            let core = driver.driver_ref();
            let target = core
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = (core.ready().make_slot(target)).expect("timer ready slot");
            let timer = driver.driver_ref().timer();
            let now = turn.turn().clock().now();
            let deadline = now.into();

            let ((), alloc) = Tracker::usage(|| {
                for step in 0..1_024 {
                    {
                        let alarm = (timer.try_alarm()).expect("timer slot");
                        alarm.arm(deadline, Waker::from(ready.target()));
                        assert!(alarm.is_armed(), "alarm {step}");
                        alarm.clear();
                        assert!(!alarm.is_armed(), "alarm {step}");
                    }
                    turn.expire();
                }
            });
            assert_eq!(alloc, (0, 0));
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
