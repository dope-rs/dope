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

use crate::common::manifold::Topology;
#[test]
fn connector_claims_shape() {
    let node = plan::Plan::<KeyTag<7>, 3>::new(
        3,
        plan::Spec::new(Duration::from_millis(1), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("connector capacity must fit its maximum");
    let needs = { (Needs::from_tree(&node)).expect("connector claims must be unique: {kind:?}") };
    let layout = {
        (needs.resolve::<Topology>()).expect("connector claims must fit the test profile: {kind:?}")
    };

    assert!(matches!(
        needs.include(Claim::new(settings::Routes::singleton::<KeyTag<7>>())),
        Err(errors::Claim::DuplicateRoute(id)) if id == route::Id::fixed::<7>()
    ));
    assert_eq!(layout.file_slots().outbound().count().get(), 3);
    assert!((layout.domains()) == (settings::Domain::fixed::<2>()));
    assert_eq!(layout.schedule().ready().count().get(), 1);
    assert_eq!(layout.schedule().timers().count().get(), 3);
}

#[test]
fn inputs_claim_domains() {
    assert!(Topology::try_domains::<plan::Local>() == Ok(settings::Domain::fixed::<2>()));
    assert!(Topology::try_domains::<plan::Local<staging::Direct>>() == Ok(settings::Domain::ONE));
    assert!(Topology::try_domains::<plan::External>() == Ok(settings::Domain::ONE));
    assert!(
        Topology::try_domains::<plan::External<staging::Direct>>() == Ok(settings::Domain::ZERO)
    );
}

#[test]
fn aux_claims_sockets() {
    let plan = plan::Plan::<KeyTag<8>, 3, plan::Side>::try_new(
        3,
        plan::Spec::new(Duration::from_millis(1), Duration::from_secs(1))
            .expect("valid retry bounds"),
    )
    .expect("side connector capacity must fit its maximum");
    let needs =
        { (Needs::from_tree(&plan)).expect("side connector claims must be unique: {kind:?}") };
    let layout = {
        (needs.resolve::<Topology>())
            .expect("side connector claims must fit the test profile: {kind:?}")
    };

    assert_eq!(layout.file_slots().outbound().count().get(), 6);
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
