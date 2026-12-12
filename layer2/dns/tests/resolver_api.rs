pub mod common;
use dope::core::driver::life::domain;

use std::{net, num::IntErrorKind, time};

use dope::{
    core::{driver::settings, executor::session::PROPAGATE},
    manifold::{service, timing::Throughput},
};
use dope_dns::{
    HostRef, Target, config,
    host::{self, Name},
    lookup::{create, refresh::Transport},
    storage,
};
use dope_test::{alloc::Tracker, reclaim::Events};
use storage::literal;

use crate::common::fixture;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn name_is_canonical() {
    let name = (Name::parse("API.Example.")).expect("canonical hostname must parse");
    assert_eq!(name.as_str(), "api.example");
    let parsed = (Name::parse("API.Ex_ample.")).expect("underscore hostname must parse");
    assert_eq!(parsed.as_str(), "api.ex_ample");
    assert!(matches!(
        Name::parse(""),
        Err(host::Error::NameLength {
            actual: 0,
            minimum: 1,
            maximum: 253,
        })
    ));
    assert!(matches!(
        Name::parse("-api.example"),
        Err(host::Error::LabelHyphen {
            index: 0,
            offset: 0,
        })
    ));
    assert!(matches!(
        Name::parse("api..example"),
        Err(host::Error::LabelLength {
            index: 1,
            actual: 0,
            minimum: 1,
            maximum: 63,
        })
    ));
    assert!(matches!(
        Name::parse(&format!("{}.example", "a".repeat(64))),
        Err(host::Error::LabelLength {
            index: 0,
            actual: 64,
            minimum: 1,
            maximum: 63,
        })
    ));
    assert!(matches!(
        Name::parse("api!.example"),
        Err(host::Error::LabelCharacter {
            index: 0,
            offset: 3,
            value: b'!',
        })
    ));
}

#[test]
fn target_kinds_differ() {
    let hostname = (Target::parse("api.example:443")).expect("hostname target must parse");
    assert!(hostname.is_name());
    assert!(
        matches!(hostname.as_ref().host(), HostRef::Name(name) if name.as_str() == "api.example")
    );
    assert_eq!(hostname.as_ref().port().get(), 443);

    let address = net::SocketAddr::V6(net::SocketAddrV6::new(
        net::Ipv6Addr::LOCALHOST,
        8443,
        19,
        7,
    ));
    let literal = (Target::try_from(address)).expect("socket address target must construct");
    assert!(!literal.is_name());
    assert!(matches!(literal.as_ref().host(), HostRef::Address(addr) if addr == address));
    assert_eq!(literal.as_ref().port().get(), address.port());
}

#[test]
fn parts_preserve_ipv6() {
    let target = (Target::try_new("2001:db8::1", 443)).expect("IPv6 target must construct");
    assert!(!target.is_name());
    assert!(
        matches!(target.as_ref().host(), HostRef::Address(net::SocketAddr::V6(addr)) if addr.ip().segments() == [0x2001, 0xdb8, 0, 0, 0, 0, 0, 1])
    );
    assert_eq!(target.as_ref().port().get(), 443);
    assert_eq!(
        Target::parse("[2001:db8::1]:443").expect("bracketed IPv6 target must parse"),
        target
    );
}

#[test]
fn rejects_unbracketed_ipv6() {
    for input in ["::1", "2001:db8::1:443", "api.example:443:53"] {
        assert_eq!(
            Target::parse(input),
            Err(dope_dns::TargetError::BracketedPort)
        );
    }
}

#[test]
fn scoped_literal_parses() {
    let target = Target::parse("[fe80::1%7]:443").expect("scoped IPv6 target must parse");
    assert!(matches!(
        target.as_ref().host(),
        HostRef::Address(net::SocketAddr::V6(address)) if address.scope_id() == 7
    ));
}

#[test]
fn zero_port_is_rejected() {
    let error = Err(dope_dns::TargetError::ZeroPort);
    assert_eq!(Target::parse("example.test:0"), error);
    let address = net::SocketAddr::from(([127, 0, 0, 1], 0));
    assert_eq!(Target::try_from(address), error);
}

#[test]
fn invalid_port_cause() {
    let result = Target::parse("api.example:not-a-port");
    assert!(matches!(
        result,
        Err(dope_dns::TargetError::InvalidPort(error))
            if error.kind() == &IntErrorKind::InvalidDigit
    ));
}

#[test]
fn clone_costs_are_exact() {
    let named = (Target::parse("api.example:443")).expect("hostname target must parse");
    let (copy, count) = Tracker::count(|| named.try_clone());
    let copy = (copy).expect("hostname target clone must allocate");
    assert_eq!(count, 1);
    assert!(copy == named);

    let literal = (Target::try_from(net::SocketAddr::from(([127, 0, 0, 1], 443))))
        .expect("literal target must construct");
    let (copy, count) = Tracker::count(|| literal.try_clone());
    let copy = (copy).expect("literal target clone must remain representable");
    assert_eq!(count, 0);
    assert!(copy == literal);
}

#[test]
fn servers_are_bounded() {
    let addrs = (1..=5).map(|last| net::SocketAddr::from(([127, 0, 0, last], 53)));
    assert!(config::Servers::try_new(addrs).is_err());
}

#[test]
fn selection_reports_bounds() {
    let empty = config::Servers::empty();
    assert_eq!(
        empty.try_get(0),
        Err(config::IndexError { index: 0, count: 0 })
    );
    let addrs = [
        net::SocketAddr::from(([127, 0, 0, 1], 53)),
        net::SocketAddr::from(([127, 0, 0, 2], 53)),
    ];
    let servers = config::Servers::try_new(addrs).expect("valid distinct resolver addresses");
    let first = servers.try_get(0).expect("first configured server");
    let last = servers.try_get(1).expect("last configured server");
    assert_eq!((*first, *last), (addrs[0], addrs[1]));
    assert_eq!(
        servers.try_get(2),
        Err(config::IndexError { index: 2, count: 2 })
    );
    assert_eq!(
        servers.try_get(usize::MAX),
        Err(config::IndexError {
            index: usize::MAX,
            count: 2
        })
    );
}

#[test]
fn duplicate_is_exact() {
    let server = net::SocketAddr::from(([127, 0, 0, 1], 53));
    let result = config::Servers::try_new([server, server]);
    assert!(matches!(
        result,
        Err(config::Error::ServerDuplicate {
            first: 0,
            duplicate: 1,
            server: seen,
        }) if seen == server
    ));
}

#[test]
fn config_rejects_mix() {
    let bind = net::SocketAddr::from(([127, 0, 0, 1], 0));
    let server = net::SocketAddr::from((net::Ipv6Addr::LOCALHOST, 53));
    let servers =
        (config::Servers::try_new([server])).expect("IPv6 resolver server must construct");
    let result = storage::Plan::<1, 4>::new(fixture::configure(servers, 2));
    assert!(matches!(
        result,
        Err(storage::Error::Config(config::Error::AddressFamily {
            bind: at,
            server: dns
        })) if at == bind && dns == server
    ));
}

#[test]
fn config_rejects_empty() {
    let result = storage::Plan::<1, 4>::new(fixture::configure(config::Servers::empty(), 2));
    assert!(matches!(
        result,
        Err(storage::Error::Config(config::Error::NoServers))
    ));
}

#[test]
fn rejects_zero() {
    let servers = (config::Servers::try_new([fixture::SERVER]))
        .expect("fixture resolver server must construct");
    let result = storage::Plan::<1, 4>::new(fixture::configure(servers, 0));
    assert!(matches!(
        result,
        Err(storage::Error::Config(config::Error::QueryAttemptsZero))
    ));
}

#[test]
fn query_budget_is_ordered() {
    let servers = (config::Servers::try_new([fixture::SERVER]))
        .expect("fixture resolver server must construct");
    let mut cfg = fixture::configure(servers, 2);
    cfg.query.attempt_timeout = time::Duration::from_secs(2);
    cfg.query.total_timeout = time::Duration::from_secs(1);
    assert!(matches!(
        storage::Plan::<1, 4>::new(cfg),
        Err(storage::Error::Config(config::Error::QueryTotalTimeoutShort { attempt, total }))
            if attempt.get() == time::Duration::from_secs(2)
                && total.get() == time::Duration::from_secs(1)
    ));
}

#[test]
fn lane_bounds_are_checked() {
    let servers = (config::Servers::try_new([fixture::SERVER]))
        .expect("fixture resolver server must construct");
    let config = fixture::configure(servers, 2);
    assert!(matches!(
        storage::Plan::<0, 4>::new(config),
        Err(storage::Error::Config(config::Error::LaneBound {
            requested: 0,
            minimum: 1,
        }))
    ));
    assert!(storage::Plan::<32_768, 1>::new(config).is_err());
}

#[test]
fn endpoint_ceiling_fits() {
    let servers = (config::Servers::try_new([fixture::SERVER]))
        .expect("fixture resolver server must construct");
    assert!(
        storage::Plan::<1, { service::MAX_ENDPOINTS }>::new(fixture::configure(servers, 2)).is_ok()
    );
}

#[test]
fn rejects_foreign_extent() {
    use dope_dns::storage::{Error, Plan};
    use o3::depot::index::bitmap;
    let servers = config::Servers::try_new([fixture::SERVER]).expect("fixture servers");
    let config = fixture::configure(servers, 1);
    let source = Plan::new(config).expect("source plan");
    let target = Plan::new(config).expect("target plan");
    let mut reports = Events::default();
    let result = domain::Generation::try_new(
        settings::Config::for_profile::<Throughput>(),
        &mut Default::default(),
    )
    .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
    .try_run(
        common::Extent { source, target },
        (),
        |(), _, _, _: &mut (), _| (),
        &mut reports,
    );
    assert!(matches!(
        result,
        Err(domain::Error::Storage(domain::Rejected {
            cause: Error::Entries(bitmap::Error {
                index: 2,
                capacity: 2
            }),
            ..
        }))
    ));
    for report in reports.0 {
        fixture::shutdown(report).expect("DNS shutdown");
    }
}

#[test]
fn literal_uses_clock() {
    use dope::manifold::service::discover::{self, Action, PollAt as _, RefreshAt as _};
    use dope_dns::lookup;

    let refresh = fixture::configure(config::Servers::empty(), 2).refresh;
    let storage = literal::Plan::new(refresh).expect("literal storage refresh must validate");
    let address = net::SocketAddr::V6(net::SocketAddrV6::new(
        net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        443,
        19,
        7,
    ));
    let target = Target::try_from(address).expect("literal target must construct");

    let mut reports = Events::default();
    domain::Generation::try_new(settings::Config::for_profile::<Throughput>(), &mut Default::default())
    .unwrap_or_else(|error| panic!("DNS driver: {:?}",error.kind())).try_run(
        storage,
        target,
        |target, storage, core, _: &mut (), _| {
            let storage = storage.pinned().get_ref();
            {
                let hostname =
                    Target::parse("api.example:443").expect("hostname target must parse");
                let failure = storage.discovery::<Transport, 1, 4>(hostname);
                assert!(matches!(
                    failure,
                    Err(create::Error::LiteralName(target)) if target.as_ref().port().get() == 443
                        && matches!(target.as_ref().host(), HostRef::Name(name) if name.as_str() == "api.example")
                ));

                let address = net::SocketAddr::from(([127, 0, 0, 1], 443));
                let target = Target::try_from(address).expect("literal target must construct");
                let copy = target
                    .try_clone()
                    .expect("literal target clone must remain representable");
                let lookup = storage
                    .discovery::<Transport, 1, 4>(copy)
                    .expect("literal discovery must have capacity");
                let borrowed = lookup.target();
                assert!(borrowed == target.as_ref());
            }
            let now = core.driver_ref().clock().now();
            let mut lookup = storage
                .discovery::<Transport, 1, 4>(target)
                .expect("literal discovery must have capacity");
            lookup.refresh_at(now, discover::Reason::Startup);
            let mut seen = false;
            if let Action::Published {
                snapshot,
                metadata,
                poll_at,
            } = lookup.poll_at(core.driver().state_token(), now, &mut None)
            {
                seen = true;
                assert_eq!(*snapshot.endpoints()[0].id(), address);
                assert!(matches!(&metadata.reason, lookup::Reason::Startup));
                assert_eq!(metadata.duration(), time::Duration::ZERO);
                assert_eq!(metadata.ttl(), time::Duration::from_secs(86_400));
                assert_eq!((metadata.refresh_in(), poll_at), (None, None));
            }
            assert!(seen);
        },
        &mut reports,
    ).unwrap_or_else(|error| panic!("DNS scope: {:?}",error.cause().map_storage(|e| &e.cause)));
    for report in reports.0 {
        fixture::shutdown(report).expect("DNS shutdown");
    }
}

#[test]
fn stops_on_clock_failure() {
    use dope::manifold::service::discover::{self, Action, PollAt as _, RefreshAt as _};
    use dope_dns::lookup::error::{Error, Kind};

    let mut refresh = fixture::configure(config::Servers::empty(), 2).refresh;
    refresh.minimum = time::Duration::MAX;
    refresh.maximum_ttl = time::Duration::MAX;
    let storage = literal::Plan::new(refresh).expect("literal storage refresh must validate");
    let target = Target::try_new("::1", 443).expect("literal target must construct");
    let mut reports = Events::default();
    domain::Generation::try_new(
        settings::Config::for_profile::<Throughput>(),
        &mut Default::default(),
    )
    .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
    .try_run(
        storage,
        target,
        |target, storage, core, _: &mut (), _| {
            let now = core.driver_ref().clock().now();
            let range = now.try_add(time::Duration::MAX).err();
            let mut lookup = storage
                .pinned()
                .get_ref()
                .discovery::<Transport, 1, 4>(target)
                .expect("literal discovery must have capacity");
            lookup.refresh_at(now, discover::Reason::Startup);
            let error = match lookup.poll_at(core.driver().state_token(), now, &mut None) {
                Action::Failed {
                    error,
                    poll_at: None,
                } => Some(error),
                _ => None,
            }
            .expect("terminal refresh failure");
            let terminal = error.terminal().expect("terminal DNS failure");
            assert!(matches!(
                terminal,
                Error::Query { kind: Kind::Clock(source), .. } if Some(source) == range
            ));
            assert_eq!(terminal.times(), error.times());
            lookup.refresh_at(now, discover::Reason::Startup);
            assert!(matches!(
                lookup.poll_at(core.driver().state_token(), now, &mut None),
                Action::Pending { poll_at: None }
            ));
        },
        &mut reports,
    )
    .unwrap_or_else(|error| panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause)));
    for report in reports.0 {
        fixture::shutdown(report).expect("DNS shutdown");
    }
}

#[test]
fn stops_on_query_deadline() {
    let servers = config::Servers::try_new([fixture::SERVER]).expect("DNS server");
    let mut config = fixture::configure(servers, 1);
    config.query.total_timeout = time::Duration::MAX;
    let mut received = Vec::new();
    let (storage, plan, layout) =
        fixture::prepare::<2, 1, 4>(config, &mut received).expect("query fixture");
    let mut reports = Events::default();
    domain::Generation::try_new(layout, &mut Default::default())
        .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
        .try_run(
            storage,
            plan,
            |plan, storage, core, domains, seed| {
                let resolver = fixture::bind(
                    plan,
                    storage.pinned().get_ref(),
                    core.driver(),
                    domains,
                    seed,
                )
                .expect("DNS install");
                use dope::manifold::service::discover::{
                    self, Action, PollAt as _, RefreshAt as _,
                };
                use dope_dns::{
                    Target,
                    lookup::{
                        error::{Error, Kind},
                        refresh::Transport,
                    },
                };
                use dope_test::harness::scenario::TIMEOUT;
                use o3::base::time::Positive;

                let now = core.driver_ref().clock().now();
                let range = now
                    .try_add(Positive::try_new(time::Duration::MAX).expect("positive total"))
                    .err();
                PROPAGATE
                    .run(core, resolver, TIMEOUT, |app| {
                        let target = Target::parse("api.example:443").expect("named target");
                        let resolver = app.root_client();
                        let mut lookup = resolver
                            .discovery::<Transport>(app.state_token(), target)
                            .expect("query lane");
                        lookup.refresh_at(now, discover::Reason::Startup);
                        assert!(matches!(
                            lookup.poll_at(app.state_token(), now, &mut None),
                            Action::Failed {
                                error: Error::Query { kind: Kind::Deadline(source), .. },
                                poll_at: None,
                            } if Some(source) == range
                        ));
                        lookup.refresh_at(now, discover::Reason::Startup);
                        assert!(matches!(
                            lookup.poll_at(app.state_token(), now, &mut None),
                            Action::Pending { poll_at: None }
                        ));
                    })
                    .expect("DNS shutdown");
            },
            &mut reports,
        )
        .unwrap_or_else(|error| panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause)));
    for report in reports.0 {
        fixture::reclaim(report).expect("DNS reclaim");
    }
}

#[test]
fn refresh_is_nominal() {
    use dope::manifold::service::health;
    use dope_dns::lookup::{Reason, refresh};

    assert!(<refresh::Transport as refresh::Policy>::reason(health::Cause::Idle).is_none());
    assert!(matches!(
        <refresh::Availability as refresh::Policy>::reason(health::Cause::Idle),
        Some(Reason::IdleFailure)
    ));
}
