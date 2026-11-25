pub mod common;

use dope_core::driver::schedule::app::step;
use dope_core::driver;
use driver::schedule;

use crate::common::{contract::admit::Admission as _, rt::Runtime};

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

            {
                let active = schedule.begin();
                let work = active.turn().maint();
                let empty = work.lease().expect("maintenance lease");
                drop(empty);
                assert_eq!(work.remaining(), schedule::LIMIT);

                let lease = work.lease().expect("maintenance lease");
                let () = lease.into_parts().1;
                assert_eq!(work.remaining(), schedule::LIMIT - 1);

                let inner = {
                    let _share = work.share::<2>();
                    assert_eq!(work.remaining(), schedule::LIMIT / 2);
                    let empty = work.lease().expect("shared maintenance lease");
                    drop(empty);
                    assert_eq!(work.remaining(), schedule::LIMIT / 2);

                    let lease = work.lease().expect("shared maintenance lease");
                    let () = lease.into_parts().1;
                    work.remaining()
                };
                assert_eq!(inner, schedule::LIMIT / 2 - 1);
                assert_eq!(work.remaining(), schedule::LIMIT - 2);
                while work.permit().is_some() {}
                assert!(work.lease().is_none());
            }

            {
                let active = schedule.begin();
                let work = active.turn().maint();
                for left in (0..schedule::LIMIT).rev() {
                    let _permit = work.permit().expect("maintenance capacity");
                    assert_eq!(work.remaining(), left);
                }
                assert!(work.permit().is_none());
            }
        };
    });
}
