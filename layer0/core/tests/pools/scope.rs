use crate::common::{UDP_CFG, driver::Quiesce as _};

use dope_core::driver::route::{KeyTag, lease};
use dope_test::{alloc::Tracker, harness::Executor};

#[test]
fn drain_free() {
    let receive = UDP_CFG.receive();
    for live in [false, true] {
        Executor((), UDP_CFG)
            .try_clean(|core, _: &mut (), seed| {
                if live {
                    let (_, routes) = seed.split();
                    let (_, first) = routes.split();
                    let (_, key) = first.rank::<0>().split();
                    let (claim, _) = lease::Claim::<KeyTag<0>>::new(key);
                    let owner = (claim, [1, 2, 3]);
                    Tracker::no_alloc(|| core.quiesce());
                    assert_eq!(owner.1, [1, 2, 3]);
                } else {
                    core.quiesce();
                    Tracker::no_alloc(|| {
                        core.quiesce();
                        assert!(core.driver().receive() == receive);
                        core.quiesce();
                    });
                }
            })
            .expect("native retirement");
    }
}
