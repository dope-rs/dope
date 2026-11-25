use dope::core::driver::route::KeyTag;

pub mod common;

use dope::core::driver::{route, settings};
use dope::core::driver::settings::errors::Claim;
use dope::manifold;
use dope::manifold::timing::Balanced;
use dope::manifold::network::connection::egress;
use dope_dns::{config, topology};

#[test]
fn rejects_invalid_bounds() {
    let result =
        topology::Plan::<KeyTag<0>, KeyTag<1>, 0, 1, 4, _>::new(dope::net::link::egress::Config::default(), ());
    assert!(matches!(
        result,
        Err(topology::Prepare::Datagram(
            manifold::ConfigError::DatagramPendingZero
        ))
    ));

    let result = topology::Plan::<KeyTag<0>, KeyTag<1>, { usize::MAX }, 1, 4, _>::new(
        dope::net::link::egress::Config::default(),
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
    let retained = dope::net::link::egress::Config::shared(dope::net::link::egress::Credit::fixed::<1, 0>());
    let result = topology::Plan::<KeyTag<0>, KeyTag<1>, 1, 1, 4, _>::new(retained, ());
    assert!(matches!(
        result,
        Err(topology::Prepare::Egress {
            required_entries,
            available_entries,
            required_resident,
            available_resident,
        }) if required_entries == dope::net::link::egress::Entries::new(1)
            && available_entries == dope::net::link::egress::Entries::new(1)
            && required_resident > dope::net::link::egress::Resident::new(0)
            && available_resident == dope::net::link::egress::Resident::new(0)
    ));
}

#[test]
fn claims_resident_domains() {
    let plan = (topology::Plan::<KeyTag<0>, KeyTag<1>, 1, 1, 4, _>::new(
        dope::net::link::egress::Config::default(),
        (),
    ))
    .expect("test DNS topology must construct");
    let needs = settings::claim::Needs::from_tree(&plan).expect("DNS resource claim");
    let baseline = settings::Config::for_profile::<Balanced>()
        .with_receive(settings::Receive::fixed::<2, 512>());
    let admitted = needs.apply_to(baseline).expect("DNS receive floor");
    assert!(admitted.receive() == settings::Datagram::fixed::<2, 1232>().receive());
    let layout = needs
        .resolve::<Balanced>()
        .expect("test DNS install plan must construct");
    assert!(layout.domains() == settings::Domain::fixed::<3>());
    assert!(layout.receive() == settings::Config::for_profile::<Balanced>().receive());
}

#[test]
fn rejects_duplicate_routes() {
    let plan = (topology::Plan::<KeyTag<7>, KeyTag<7>, 1, 1, 4, _>::new(
        dope::net::link::egress::Config::default(),
        (),
    ))
    .expect("duplicate-route topology must construct");
    let result = settings::claim::Needs::from_tree(&plan);
    assert!(matches!(
        result,
        Err(Claim::DuplicateRoute(id)) if id == route::Id::fixed::<7>()
    ));
}
