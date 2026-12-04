use dope::core::dope_sys::io::reactor::event::Reclaimed;
use dope::core::driver::settings::Config;
use dope::core::executor::Build as _;
use dope::manifold::timing::Throughput;
use o3::base::num::Epoch;
use std::pin::pin;

use dope::core::driver::schedule::ready::Readiness;
use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule,
};
use dope::core::executor::task::{
    context::Context,
    wait::{Capacity, Notifier, Queue, Registration, Waiter},
};
use dope_test::{alloc::Tracker, reclaim::Events};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn wakes_after_cancellation() {
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, scope| {
            let (_, context, control) = scope.split();
            let turn = control.begin();
            let driver = context.context();
            let site = driver.driver_ref();
            let keys = [0_u16, 1].map(|index| {
                site.targets::<KeyTag<0>>()
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch()
            });
            let [first, second] = keys.map(|key| site.ready().make_slot(key).expect("ready slot"));
            let queue = Queue::new(site, Capacity::new(3));
            let notifier = Notifier::new(site, Capacity::new(2));
            let left = pin!(Waiter::new());
            let right = pin!(Waiter::new());
            for _ in 0..2 {
                for (target, waiter) in [
                    (first.target(), left.as_ref()),
                    (second.target(), right.as_ref()),
                ] {
                    {
                        let cx = Context::new(target, turn.turn().app(), &mut *driver);
                        assert!(queue.try_register(waiter, &cx).is_ok());
                    };
                }
                {
                    let canceled = pin!(Waiter::new());
                    {
                        let cx = Context::new(first.target(), turn.turn().app(), &mut *driver);
                        assert!(queue.try_register(canceled.as_ref(), &cx).is_ok());
                    };
                }
                assert_eq!(queue.len().get(), 2);
                let ((), usage) = Tracker::usage(|| queue.wake_all());
                assert_eq!(usage, (0, 0));
                assert_eq!(queue.len().get(), 0);
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Vacant));
                assert!(matches!(
                    (first.take(), second.take()),
                    (Readiness::Ready, Readiness::Ready)
                ));
            }
            let work = turn.turn().app();
            {
                let cx = Context::new(first.target(), work, &mut *driver);
                for waiter in [left.as_ref(), right.as_ref()] {
                    assert!(notifier.try_register(waiter, &cx).is_ok());
                }
                notifier.notify();
                let before = work.remaining();
                notifier.flush(work);
                assert_eq!(work.remaining(), before - 1);
                assert!(notifier.is_pending());
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Active));

                assert!(notifier.try_register(left.as_ref(), &cx).is_ok());
                {
                    let _share = work.share::<{ schedule::LIMIT }>();
                    let _permit = work.permit().expect("one credit");
                    notifier.flush(work);
                    assert_eq!(work.remaining(), 0);
                    assert!(notifier.is_pending());
                    assert!(matches!(left.registration(), Registration::Active));
                    assert!(matches!(right.registration(), Registration::Active));
                }
                notifier.flush(work);
                assert!(!notifier.is_pending());
                assert!(matches!(right.registration(), Registration::Vacant));
                let before = work.remaining();
                notifier.flush(work);
                assert_eq!(work.remaining(), before);
                assert!(matches!(left.registration(), Registration::Active));

                assert!(notifier.try_register(right.as_ref(), &cx).is_ok());
                notifier.notify();
                left.as_ref().unregister();
                notifier.notify();
                assert!(notifier.try_register(left.as_ref(), &cx).is_ok());
                notifier.flush(work);
                assert!(!notifier.is_pending());
                assert!(matches!(left.registration(), Registration::Active));

                notifier.notify();
                left.as_ref().unregister();
                notifier.flush(work);
                assert!(!notifier.is_pending());
            };
        },
        |native| native.expect("driver lifecycle"),
    );
    for event in reports.0 {
        assert!(matches!(event, Reclaimed::Shutdown));
    }
}
