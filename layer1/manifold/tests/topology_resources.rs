pub mod common;

use std::time::Duration;

use dope_core::driver::{
    route,
    route::KeyTag,
    settings,
    settings::{
        claim::{Claim, Needs},
        errors,
    },
};
use dope_manifold::{client::session::codec::staging, network::client::topology::plan};

use crate::common::manifold::{Topology, profile::domains};

#[test]
fn connector_claims_shape() {
    let spec = plan::Spec::new(Duration::from_millis(1), Duration::from_secs(1)).expect("retry");
    let node = plan::Plan::<KeyTag<7>, 3>::new(3, spec).expect("connector");
    let side = plan::Plan::<KeyTag<8>, 3, plan::Side>::try_new(3, spec).expect("side");
    let needs = Needs::from_tree(&node).expect("main claims");
    let aux = Needs::from_tree(&side).expect("side claims");
    let [layout, side] = [&needs, &aux].map(|claims| claims.resolve::<Topology>().expect("layout"));
    assert!(matches!(
        needs.include(Claim::new(settings::Routes::singleton::<KeyTag<7>>())),
        Err(errors::Claim::DuplicateRoute(id)) if id == route::Id::fixed::<7>()
    ));
    assert_eq!(layout.file_slots().outbound().count().get(), 3);
    assert_eq!(side.file_slots().outbound().count().get(), 6);
    assert_eq!(domains(&node), 2);
    assert_eq!(layout.schedule().ready().count().get(), 1);
    assert_eq!(layout.schedule().timers().count().get(), 3);
}

#[test]
fn inputs_claim_domains() {
    assert!(Topology::try_domains::<plan::Local>() == Ok(2));
    assert!(Topology::try_domains::<plan::Local<staging::Direct>>() == Ok(1));
    assert!(Topology::try_domains::<plan::External>() == Ok(1));
    assert!(Topology::try_domains::<plan::External<staging::Direct>>() == Ok(0));
}

#[test]
fn capacity_fails_early() {
    let node = plan::Plan::<KeyTag<7>, 1>::new(
        2,
        plan::Spec::new(Duration::from_millis(1), Duration::from_secs(1))
            .expect("valid retry bounds"),
    );

    assert!(matches!(
        node,
        Err(errors::Claim::DescriptorConnectionsOutOfRange {
            actual: 2,
            minimum: 1,
            maximum: 1,
        })
    ));
}
