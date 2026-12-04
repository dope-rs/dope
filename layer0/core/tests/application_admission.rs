use dope_core::driver::settings;
use dope_core::executor::Build as _;
use dope_test::reclaim::Events;
pub mod common;

use dope_core::driver;
use dope_core::driver::schedule::app::step;
use driver::schedule;

use crate::common::rt::profile;

#[test]
fn is_atomic() {
    let mut reports = Events(Vec::new());
    ().run(
        settings::Config::for_profile::<profile::Datagram<2, 8>>(),
        (),
        (),
        &mut reports,
        |_, _, core| {
            {
                let (_, _, schedule) = core.split();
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
        },
        |native| native.expect("native retirement"),
    );
    reports.assert_empty();
}
