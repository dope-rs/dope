use dope::core::driver::route::KeyTag;

use dope::core::driver::settings::claim::Needs;
use dope::core::driver::settings::errors::Claim;
use dope::core::driver::{route, settings};
use dope::manifold;
use dope::manifold::timing::Balanced;
use dope::net::link::egress;
use dope_dns::{config, topology};
use o3::buffer::resident::Domain;

#[test]
fn rejects_invalid_bounds() {
    let result =
        topology::Plan::<KeyTag<0>, KeyTag<1>, 0, 1, 4, _>::new(egress::Config::default(), ());
    assert!(matches!(
        result,
        Err(topology::Prepare::Datagram(
            manifold::ConfigError::DatagramPendingZero
        ))
    ));

    let result = topology::Plan::<KeyTag<0>, KeyTag<1>, { usize::MAX }, 1, 4, _>::new(
        egress::Config::default(),
        (),
    );
    assert!(matches!(
        result,
        Err(topology::Prepare::Config(error))
            if std::matches!(
                error,
                config::Error::OutboundBytes {
                    outbound: usize::MAX,
                    per_query: bytes,
                } if bytes > 1
            )
    ));
}

#[test]
fn rejects_stream_egress() {
    let retained = egress::Config::shared(egress::Credit::fixed::<1, 0>());
    let result = topology::Plan::<KeyTag<0>, KeyTag<1>, 1, 1, 4, _>::new(retained, ());
    assert!(matches!(
        result,
        Err(topology::Prepare::Egress {
            required_entries,
            available_entries,
            required_resident,
            available_resident,
        }) if required_entries == egress::Entries::new(1)
            && available_entries == egress::Entries::new(1)
            && required_resident > egress::Resident::new(0)
            && available_resident == egress::Resident::new(0)
    ));
}

#[test]
fn claims_resident_domains() {
    let plan =
        (topology::Plan::<KeyTag<0>, KeyTag<1>, 1, 1, 4, _>::new(egress::Config::default(), ()))
            .expect("test DNS topology must construct");
    let needs = Needs::from_tree(&plan).expect("DNS resource claim");
    let baseline = settings::Config::for_profile::<Balanced>()
        .with_receive(settings::Receive::fixed::<2, 512>());
    let admitted = needs.apply_to(baseline).expect("DNS receive floor");
    assert!(admitted.receive() == settings::Datagram::fixed::<2, 1232>().receive());
    let layout = needs
        .resolve::<Balanced>()
        .expect("test DNS install plan must construct");
    type Plan = topology::Plan<KeyTag<0>, KeyTag<1>, 1, 1, 4, ()>;
    assert_eq!(
        size_of::<<Plan as settings::Resource>::Domains>(),
        3 * size_of::<Domain>()
    );
    assert!(layout.receive() == settings::Config::for_profile::<Balanced>().receive());
}

#[test]
fn rejects_duplicate_routes() {
    let plan =
        (topology::Plan::<KeyTag<7>, KeyTag<7>, 1, 1, 4, _>::new(egress::Config::default(), ()))
            .expect("duplicate-route topology must construct");
    let result = Needs::from_tree(&plan);
    assert!(matches!(
        result,
        Err(Claim::DuplicateRoute(id)) if id == route::Id::fixed::<7>()
    ));
}
