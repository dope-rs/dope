use dope::core::driver::{
    route::{self, KeyTag},
    settings::{self, claim::Needs, errors::Claim},
};
use dope::manifold::{ConfigError, timing::Balanced};
use dope::net::link::egress;
use dope_dns::{
    config,
    topology::{self, Prepare},
};
use o3::buffer::resident::Domain;

type Plan<const OUTBOUND: usize, const UDP: u8 = 0, const TCP: u8 = 1> =
    topology::Plan<KeyTag<UDP>, KeyTag<TCP>, OUTBOUND, 1, 4, ()>;

#[test]
fn rejects_invalid_bounds() {
    assert!(matches!(
        Plan::<0>::new(egress::Config::default(), ()),
        Err(Prepare::Datagram(ConfigError::DatagramPendingZero))
    ));
    assert!(matches!(
        Plan::<{ usize::MAX }>::new(egress::Config::default(), ()),
        Err(Prepare::Config(config::Error::OutboundBytes {
            outbound: usize::MAX,
            per_query,
        })) if per_query > 1
    ));
    let retained = egress::Config::shared(egress::Credit::fixed::<1, 0>());
    assert!(matches!(
        Plan::<1>::new(retained, ()),
        Err(Prepare::Egress {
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
    let plan = Plan::<1>::new(egress::Config::default(), ()).expect("DNS topology");
    let needs = Needs::from_tree(&plan).expect("DNS resource claim");
    let defaults = settings::Config::for_profile::<Balanced>();
    let baseline = defaults.with_receive(settings::Receive::fixed::<2, 512>());
    let admitted = needs.apply_to(baseline).expect("DNS receive floor");
    assert!(admitted.receive() == settings::Datagram::fixed::<2, 1232>().receive());
    let layout = needs.resolve::<Balanced>().expect("DNS install plan");
    assert_eq!(
        size_of::<<Plan<1> as settings::Resource>::Domains>(),
        3 * size_of::<Domain>()
    );
    assert!(layout.receive() == defaults.receive());
}

#[test]
fn rejects_duplicate_routes() {
    let plan = Plan::<1, 7, 7>::new(egress::Config::default(), ()).expect("DNS topology");
    assert!(matches!(
        Needs::from_tree(&plan),
        Err(Claim::DuplicateRoute(id)) if id == route::Id::fixed::<7>()
    ));
}
