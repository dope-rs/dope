use dope_core::driver::settings::Config;

use crate::common::rt::profile;
use dope_core::driver::route::{KeyTag, lease};
pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use dope_test::alloc::Tracker;
use dope_test::harness::Executor;

#[test]
fn reuses_quiescent_config() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let receive = config.receive();

    Executor((), config)
        .try_clean(|core, _: &mut (), _| {
            core.quiesce();
            Tracker::no_alloc(|| {
                core.quiesce();
                assert!(core.driver().receive() == receive);
                core.quiesce();
            });
        })
        .expect("native retirement");
}

#[test]
fn retains_live_claim() {
    Executor((), Config::for_profile::<profile::Datagram<2, 8>>())
        .try_clean(|core, _: &mut (), seed| {
            let (_, routes) = seed.split();
            let (_, first) = routes.split();
            let (_, key) = first.rank::<0>().split();
            let (claim, _) = lease::Claim::<KeyTag<0>>::new(key);
            let owner = (claim, [1, 2, 3]);
            Tracker::no_alloc(|| core.quiesce());
            assert_eq!(owner.1, [1, 2, 3]);
        })
        .expect("native retirement");
}
