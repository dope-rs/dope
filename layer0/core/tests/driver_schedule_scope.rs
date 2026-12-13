use dope_core::driver::{
    route::{KeyTag, lease},
    settings::Config,
};
use dope_test::{alloc::Tracker, harness::Executor, setup::profile};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn quiesces_without_alloc() {
    let config = Config::for_profile::<profile::Datagram<2, 8>>();
    let receive = config.receive();
    for live in [false, true] {
        Executor((), config)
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
