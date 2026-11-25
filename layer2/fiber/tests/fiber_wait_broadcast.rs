use std::pin::pin;

use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
    schedule,
};
use dope_fiber::{
    context::Context,
    wait::{Capacity, Notifier, Queue, Registration, Waiter},
};
use dope_test::alloc::Tracker;

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn wakes_after_cancellation() {
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .with_turn(
        |turn, mut driver| {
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
                        let cx = ::core::pin::pin!(Context::new(
                            target,
                            turn.turn().app(),
                            driver.reborrow(),
                        ));
                        assert!(queue.try_register(waiter, cx.as_ref()).is_ok());
                    };
                }
                {
                    let canceled = pin!(Waiter::new());
                    {
                        let cx = ::core::pin::pin!(Context::new(
                            first.target(),
                            turn.turn().app(),
                            driver.reborrow(),
                        ));
                        assert!(queue.try_register(canceled.as_ref(), cx.as_ref()).is_ok());
                    };
                }
                assert_eq!(queue.len().get(), 2);
                let ((), usage) = Tracker::usage(|| queue.wake_all());
                assert_eq!(usage, (0, 0));
                assert_eq!(queue.len().get(), 0);
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Vacant));
                assert_eq!(
                    turn.ready()
                        .drain(|token| assert!(keys.iter().any(|key| key.matches(token))))
                        .map_or(0, |count| count.get()),
                    2
                );
            }
            let work = turn.turn().app();
            {
                let cx = ::core::pin::pin!(Context::new(first.target(), work, driver.reborrow(),));
                for waiter in [left.as_ref(), right.as_ref()] {
                    assert!(notifier.try_register(waiter, cx.as_ref()).is_ok());
                }
                notifier.notify();
                let before = work.remaining();
                notifier.flush(work);
                assert_eq!(work.remaining(), before - 1);
                assert!(notifier.is_pending());
                assert!(matches!(left.registration(), Registration::Vacant));
                assert!(matches!(right.registration(), Registration::Active));

                assert!(notifier.try_register(left.as_ref(), cx.as_ref()).is_ok());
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

                assert!(notifier.try_register(right.as_ref(), cx.as_ref()).is_ok());
                notifier.notify();
                left.as_ref().unregister();
                notifier.notify();
                assert!(notifier.try_register(left.as_ref(), cx.as_ref()).is_ok());
                notifier.flush(work);
                assert!(!notifier.is_pending());
                assert!(matches!(left.registration(), Registration::Active));

                notifier.notify();
                left.as_ref().unregister();
                notifier.flush(work);
                assert!(!notifier.is_pending());
            };
        },
        |event| {
                assert!(matches!(event, dope::core::io::Reclaimed::Shutdown));
            },
        |result| {
            result
                .as_ref()
                .map_err(|error| error.cause())
                .expect("driver lifecycle");
        },
    );
}
