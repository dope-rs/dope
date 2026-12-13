pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::ready::wake::Address,
    settings,
};
use dope_test::alloc::Tracker;
use dope_test::harness::Executor;
use dope_test::setup::support::Targets as _;
use settings::demands::slots;

#[test]
fn reuses_slot_no_alloc() {
    let config = settings::Config::default();
    let config = config.set_schedule(settings::Schedule::new(
        config.schedule().ready(),
        slots::Slots::fixed::<1>(),
    ));
    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            let (_, life, schedule) = core.split();
            let mut turn = schedule.begin();
            let driver = life.driver_ref();
            let target = driver.tuned_target::<KeyTag<0>>(SlotIndex::ZERO).dispatch();
            let ready = driver.ready().make_slot(target).expect("timer ready slot");
            let address = Address::from(ready.target());
            let timer = driver.timer();
            let now = turn.turn().clock().now();
            let deadline = now.into();

            Tracker::no_alloc(|| {
                for step in 0..1_024 {
                    {
                        let alarm = (timer.try_alarm()).expect("timer slot");
                        alarm.arm(deadline, address);
                        assert!(alarm.is_armed(), "alarm {step}");
                        alarm.clear();
                        assert!(!alarm.is_armed(), "alarm {step}");
                    }
                    turn.expire();
                }
            });
        })
        .expect("native retirement");
}
