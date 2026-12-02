pub mod common;

use dope_core::driver::schedule::app::step;
use dope_core::driver;
use driver::schedule;

use crate::common::rt::Runtime;

#[test]
fn is_atomic() {
    Runtime::quic::<2, 8>().run(|scope| {
        {
            let (_, _, mut schedule) = scope.split();
            {
                let active = schedule.begin();
                let work = active.turn().app();
                let lease = work.lease().expect("application lease");
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
                drop(lease);
                assert_eq!(work.remaining(), schedule::LIMIT);

                for _ in 0..schedule::LIMIT {
                    let lease = work.lease().expect("application lease");
                    let direct = step::Receipt::direct(lease.commit());
                    assert!((direct.settle(step::Flow::Batch)) == (step::Flow::Batch));
                }
                assert_eq!(work.remaining(), 0);
                assert!(work.permit().is_none());
                assert!(work.lease().is_none());

            }

            {
                let active = schedule.begin();
                let work = active.turn().app();
                assert_eq!(work.remaining(), schedule::LIMIT);

                let permit = work.permit().expect("application permit");
                let receipt = step::Receipt::direct(permit);
                let yielded = receipt.settle(step::Flow::Yield);
                assert!((yielded) == (step::Flow::Yield));
                assert_eq!(work.remaining(), schedule::LIMIT - 1);
            }

        };
    });
}
