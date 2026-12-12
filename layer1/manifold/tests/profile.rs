use std::{
    net::{Ipv4Addr, SocketAddr},
    num::NonZero,
    pin::pin,
};
pub mod common;

use crate::common::manifold::profile::DriverOnly;
use dope_core::driver::{
    route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
    settings::{Config, Progress, claim::Needs},
};
use dope_manifold::{
    app::receive::{Borrowed, Delivery, Retained, Scoped},
    network::{
        datagram::{RejectCause, plan},
        listener::topology::Layout,
    },
    timing::{Balanced, Throughput},
};
use dope_test::harness::Executor;
use o3::base::num::Epoch;

#[test]
fn completion_progress() {
    for mode in [
        Config::for_profile::<Balanced>().progress(),
        Config::for_profile::<Throughput>().progress(),
    ] {
        assert!(mode == Progress::BatchedWhenSupported);
    }
}

#[test]
fn receive_domains() {
    let cap = Capacity::fixed::<1>();
    let borrowed = Layout::<KeyTag<0>, Delivery<Borrowed, false, false>>::new(cap);
    let coupled = Layout::<KeyTag<0>, Delivery<Borrowed, false, true>>::new(cap);
    let gated = Layout::<KeyTag<0>, Delivery<Borrowed, true, true>>::new(cap);
    let owned = Layout::<KeyTag<0>, Delivery<Retained, false, false>>::new(cap);
    let scoped = Layout::<KeyTag<0>, Delivery<Scoped, false, false>>::new(cap);
    assert!(DriverOnly::try_domains(borrowed) == Ok(0));
    assert!(DriverOnly::try_domains(coupled) == Ok(0));
    assert!(DriverOnly::try_domains(gated) == Ok(0));
    assert!(DriverOnly::try_domains(owned) == Ok(0));
    assert!(DriverOnly::try_domains(scoped) == Ok(1));

    let second = Layout::<KeyTag<1>, Delivery<Scoped, false, false>>::new(cap);
    assert!(DriverOnly::try_domains((scoped, second)) == Ok(2));
}

#[test]
fn datagram_domains() {
    let recv = plan::Config::new(1, 0, 1).expect("one receive slot");
    let send = plan::Config::new(1, 1, 1).expect("one send slot");
    for (config, domain, expected) in [
        (recv, 0, (false, false)),
        (recv.retain_slots(NonZero::<usize>::MIN), 1, (true, false)),
        (send, 1, (false, true)),
        (send.retain_slots(NonZero::<usize>::MIN), 2, (true, true)),
    ] {
        let plan = plan::Plan::<KeyTag<0>>::new(config);
        let config = Needs::new()
            .include(plan.claim())
            .expect("datagram claim")
            .resolve::<DriverOnly>()
            .expect("datagram settings");
        Executor::audit(
            config,
            [<FrameworkTag<kind::Any> as Tag>::ROUTE],
            |core, domains, seed| {
                let driver = core.driver();
                let socket = plan
                    .prepare::<Vec<u8>>(driver, common::route(seed), Epoch::INITIAL, domains)
                    .expect("datagram preparation")
                    .bind::<false>(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)), driver)
                    .expect("datagram bind");
                let addr = socket.local_addr();
                let receive = socket.retainer().residency().is_some();
                let queued = pin!(socket).queue_to(vec![1], addr);
                if let Err(rejected) = &queued {
                    assert_eq!(rejected.cause(), RejectCause::BudgetMissing { required: 1 });
                }
                assert!(usize::from(receive) + usize::from(queued.is_ok()) == domain);
                assert_eq!((receive, queued.is_ok()), expected);
            },
        );
    }
}
