pub mod common;

use std::{net, num::IntErrorKind, time::Duration};

use dope::{
    core::{
        driver::{life::domain, route, schedule::clock::Moment, settings},
        executor::session::PROPAGATE,
    },
    manifold::{
        service::{
            self,
            discover::{self, Action, PollAt as _, RefreshAt as _},
            health,
        },
        timing::Throughput,
    },
};
use dope_dns::{
    HostRef, Target, TargetError, config,
    host::{self, Name},
    lookup::{
        Discovery, Reason, create,
        error::{Error, Kind},
        refresh::{self, Transport},
    },
    storage::{self, Plan, literal},
};
use dope_test::{
    alloc::Tracker,
    harness::{Executor, scenario::TIMEOUT},
    reclaim::Events,
};
use o3::base::{cell::region, time::Positive};

use crate::common::fixture;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

fn local(attempts: u8) -> config::Config {
    let servers = config::Servers::try_new([fixture::SERVER]).expect("DNS server");
    fixture::configure(servers, attempts)
}

#[test]
fn name_is_canonical() {
    for (input, expected) in [
        ("API.Example.", "api.example"),
        ("API.Ex_ample.", "api.ex_ample"),
    ] {
        assert_eq!(Name::parse(input).expect("hostname").as_str(), expected);
    }
    assert_eq!(
        Name::parse(""),
        Err(host::Error::NameLength {
            actual: 0,
            minimum: 1,
            maximum: 253,
        })
    );
    assert_eq!(
        Name::parse("-api.example"),
        Err(host::Error::LabelHyphen {
            index: 0,
            offset: 0,
        })
    );
    for (input, index, actual) in [
        ("api..example", 1, 0),
        (
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.example",
            0,
            64,
        ),
    ] {
        assert_eq!(
            Name::parse(input),
            Err(host::Error::LabelLength {
                index,
                actual,
                minimum: 1,
                maximum: 63
            })
        );
    }
    assert_eq!(
        Name::parse("api!.example"),
        Err(host::Error::LabelCharacter {
            index: 0,
            offset: 3,
            value: b'!',
        })
    );
}

#[test]
fn target_kinds_differ() {
    let hostname = Target::parse("api.example:443").expect("hostname target");
    assert!(hostname.is_name());
    let name = hostname.as_ref();
    assert!(matches!(name.host(), HostRef::Name(name) if name.as_str() == "api.example"));
    assert_eq!(name.port().get(), 443);
    let address = net::SocketAddr::V6(net::SocketAddrV6::new(
        net::Ipv6Addr::LOCALHOST,
        8443,
        19,
        7,
    ));
    let literal = Target::try_from(address).expect("IPv6 socket");
    assert!(!literal.is_name());
    let view = literal.as_ref();
    assert_eq!(view.host(), HostRef::Address(address));
    assert_eq!(view.port().get(), address.port());

    let local = net::SocketAddr::from(([127, 0, 0, 1], 443));
    for (target, expected) in [
        (hostname, 1),
        (Target::try_from(local).expect("IPv4 socket"), 0),
    ] {
        let (copy, count) = Tracker::count(|| target.try_clone());
        assert_eq!(count, expected);
        assert_eq!(copy.expect("target clone"), target);
    }
}

#[test]
fn parts_preserve_ipv6() {
    let target = Target::try_new("2001:db8::1", 443).expect("IPv6 target");
    assert!(!target.is_name());
    let view = target.as_ref();
    let HostRef::Address(net::SocketAddr::V6(addr)) = view.host() else {
        panic!("expected IPv6")
    };
    assert_eq!(addr.ip().segments(), [0x2001, 0xdb8, 0, 0, 0, 0, 0, 1]);
    assert_eq!(view.port().get(), 443);
    assert_eq!(Target::parse("[2001:db8::1]:443"), Ok(target));
    let scoped = Target::parse("[fe80::1%7]:443").expect("scoped IPv6");
    assert!(matches!(
        scoped.as_ref().host(),
        HostRef::Address(net::SocketAddr::V6(address)) if address.scope_id() == 7
    ));
}

#[test]
fn bad_ports() {
    for input in ["::1", "2001:db8::1:443", "api.example:443:53"] {
        assert_eq!(Target::parse(input), Err(TargetError::BracketedPort));
    }
    let error = Err(TargetError::ZeroPort);
    assert_eq!(Target::parse("example.test:0"), error);
    let address = net::SocketAddr::from(([127, 0, 0, 1], 0));
    assert_eq!(Target::try_from(address), error);
    assert!(matches!(
        Target::parse("api.example:not-a-port"),
        Err(TargetError::InvalidPort(error))
            if error.kind() == &IntErrorKind::InvalidDigit
    ));
}

#[test]
fn servers_are_bounded() {
    let addrs = (1..=5).map(|last| net::SocketAddr::from(([127, 0, 0, last], 53)));
    assert_eq!(
        config::Servers::try_new(addrs).err(),
        Some(config::Error::ServerCount {
            limit: 4,
            server: net::SocketAddr::from(([127, 0, 0, 5], 53))
        })
    );
    let server = fixture::SERVER;
    assert_eq!(
        config::Servers::try_new([server, server]).err(),
        Some(config::Error::ServerDuplicate {
            first: 0,
            duplicate: 1,
            server
        })
    );
}

#[test]
fn selection_reports_bounds() {
    let empty = config::Servers::empty();
    assert_eq!(
        empty.try_get(0),
        Err(config::IndexError { index: 0, count: 0 })
    );
    let addrs = [fixture::SERVER, net::SocketAddr::from(([127, 0, 0, 2], 53))];
    let servers = config::Servers::try_new(addrs).expect("valid distinct resolver addresses");
    for (index, address) in addrs.iter().enumerate() {
        assert_eq!(servers.try_get(index), Ok(address));
    }
    for index in [2, usize::MAX] {
        assert_eq!(
            servers.try_get(index),
            Err(config::IndexError { index, count: 2 })
        );
    }
}

fn rejects<const L: usize, const A: usize>(cfg: config::Config, expected: config::Error) {
    let Err(storage::Error::Config(error)) = Plan::<L, A>::new(cfg) else {
        panic!("expected DNS configuration error")
    };
    assert_eq!(error, expected);
}

#[test]
fn bad_config() {
    use config::Error::*;

    let server = net::SocketAddr::from((net::Ipv6Addr::LOCALHOST, 53));
    let servers = config::Servers::try_new([server]).expect("IPv6 resolver");
    let bind = net::SocketAddr::from(([127, 0, 0, 1], 0));
    rejects::<1, 4>(
        fixture::configure(servers, 2),
        AddressFamily { bind, server },
    );
    rejects::<1, 4>(fixture::configure(config::Servers::empty(), 2), NoServers);
    rejects::<1, 4>(local(0), QueryAttemptsZero);

    let config = local(2);
    let mut short = config;
    let attempt = Positive::from_secs::<2>();
    let total = Positive::from_secs::<1>();
    short.query.attempt_timeout = attempt.get();
    short.query.total_timeout = total.get();
    rejects::<1, 4>(short, QueryTotalTimeoutShort { attempt, total });

    let mut backoff = config;
    backoff.refresh.backoff.base = Duration::ZERO;
    rejects::<1, 4>(backoff, RefreshBackoffBaseZero);
    let base = Duration::from_secs(2);
    let maximum = Duration::from_secs(1);
    backoff.refresh.backoff = config::Backoff { base, max: maximum };
    assert_eq!(
        literal::Plan::new(backoff.refresh).err(),
        Some(RefreshBackoffOrder { base, maximum })
    );
}

#[test]
fn lane_bounds_are_checked() {
    let config = local(2);
    rejects::<0, 4>(
        config,
        config::Error::LaneBound {
            requested: 0,
            minimum: 1,
        },
    );
    rejects::<32_768, 1>(
        config,
        config::Error::LaneAddressSpace {
            requested: 32_768,
            limit: 32_767,
        },
    );
    assert!(Plan::<1, { service::MAX_ENDPOINTS }>::new(config).is_ok());
}

#[test]
fn rejects_foreign_extent() {
    use o3::depot::Bounds;
    let config = local(1);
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
            cause: storage::Error::Entries(Bounds {
                index: 2,
                capacity: 2
            }),
            ..
        }))
    ));
    fixture::reclaim::<false>(reports).expect("DNS shutdown");
}

#[test]
fn literal_uses_clock() {
    let refresh = fixture::configure(config::Servers::empty(), 2).refresh;
    let storage = literal::Plan::new(refresh).expect("literal storage");
    let address = net::SocketAddr::V6(net::SocketAddrV6::new(
        net::Ipv6Addr::new(0xfe80, 0, 0, 0, 0, 0, 0, 1),
        443,
        19,
        7,
    ));
    let target = Target::try_from(address).expect("literal target");

    Executor::stored::<_, route::Id, 0, ()>(
        settings::Config::for_profile::<Throughput>(),
        storage,
        [],
        |storage, core, _, _| {
            let storage = storage.pinned().get_ref();
            {
                let hostname = Target::parse("api.example:443").expect("hostname");
                let Err(create::Error::LiteralName(target)) =
                    storage.discovery::<Transport, 1, 4>(hostname)
                else {
                    panic!("expected rejected hostname")
                };
                let view = target.as_ref();
                assert_eq!(view.port().get(), 443);
                assert!(
                    matches!(view.host(), HostRef::Name(name) if name.as_str() == "api.example")
                );

                let address = net::SocketAddr::from(([127, 0, 0, 1], 443));
                let target = Target::try_from(address).expect("IPv4 target");
                let copy = target.try_clone().expect("literal clone");
                let lookup = storage
                    .discovery::<Transport, 1, 4>(copy)
                    .expect("literal discovery must have capacity");
                assert_eq!(lookup.target(), target.as_ref());
            }
            let now = core.driver_ref().clock().now();
            let mut lookup = storage
                .discovery::<Transport, 1, 4>(target)
                .expect("literal discovery must have capacity");
            lookup.refresh_at(now, discover::Reason::Startup);
            let mut result = None;
            let Action::Published {
                snapshot,
                metadata,
                poll_at,
            } = lookup.poll_at(core.driver().state_token(), now, &mut result)
            else {
                panic!("literal not published")
            };
            assert_eq!(*snapshot.endpoints()[0].id(), address);
            assert!(matches!(&metadata.reason, Reason::Startup));
            assert_eq!(metadata.duration(), Duration::ZERO);
            assert_eq!(metadata.ttl(), Duration::from_secs(86_400));
            assert_eq!((metadata.refresh_in(), poll_at), (None, None));
        },
    );
}

fn assert_stop<'d, B>(
    lookup: &mut Discovery<'_, '_, 'd, Transport, 1, 4, B>,
    token: &mut region::Token<region::Identity<'d, 1>>,
    now: Moment<'d>,
    expected: Kind,
) {
    lookup.refresh_at(now, discover::Reason::Startup);
    let Action::Failed {
        error: error @ Error::Query { kind, .. },
        poll_at: None,
    } = lookup.poll_at(token, now, &mut None)
    else {
        panic!("expected DNS query failure")
    };
    assert_eq!(kind, expected);
    let terminal = error.terminal().expect("terminal DNS failure");
    assert!(matches!(terminal, Error::Query { kind, .. } if kind == expected));
    assert_eq!(terminal.times(), error.times());
    lookup.refresh_at(now, discover::Reason::Startup);
    assert!(matches!(
        lookup.poll_at(token, now, &mut None),
        Action::Pending { poll_at: None }
    ));
}

#[test]
fn stops_on_clock_failure() {
    let mut refresh = fixture::configure(config::Servers::empty(), 2).refresh;
    refresh.minimum = Duration::MAX;
    refresh.maximum_ttl = Duration::MAX;
    let storage = literal::Plan::new(refresh).expect("literal storage refresh must validate");
    let target = Target::try_new("::1", 443).expect("literal target must construct");
    Executor::stored::<_, route::Id, 0, ()>(
        settings::Config::for_profile::<Throughput>(),
        storage,
        [],
        |storage, core, _, _| {
            let now = core.driver_ref().clock().now();
            let Err(range) = now.try_add(Duration::MAX) else {
                panic!("expected TTL overflow")
            };
            let mut lookup = storage
                .pinned()
                .get_ref()
                .discovery::<Transport, 1, 4>(target)
                .expect("literal discovery must have capacity");
            assert_stop(
                &mut lookup,
                core.driver().state_token(),
                now,
                Kind::Clock(range),
            );
        },
    );
}

#[test]
fn stops_on_query_deadline() {
    let mut config = local(1);
    config.query.total_timeout = Duration::MAX;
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
                let resolver = fixture::bind(plan, storage, core.driver(), domains, seed)
                    .expect("DNS install");

                let now = core.driver_ref().clock().now();
                let total = Positive::try_new(Duration::MAX).expect("positive total");
                let Err(range) = now.try_add(total) else {
                    panic!("expected deadline overflow")
                };
                PROPAGATE
                    .run(core, resolver, TIMEOUT, |app| {
                        let target = Target::parse("api.example:443").expect("named target");
                        let resolver = app.root_client();
                        let mut lookup = resolver
                            .discovery::<Transport>(app.state_token(), target)
                            .expect("query lane");
                        assert_stop(&mut lookup, app.state_token(), now, Kind::Deadline(range));
                    })
                    .expect("DNS shutdown");
            },
            &mut reports,
        )
        .unwrap_or_else(|error| panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause)));
    fixture::reclaim::<true>(reports).expect("DNS reclaim");
}

#[test]
fn refresh_is_nominal() {
    assert!(<refresh::Transport as refresh::Policy>::reason(health::Cause::Idle).is_none());
    assert!(matches!(
        <refresh::Availability as refresh::Policy>::reason(health::Cause::Idle),
        Some(Reason::IdleFailure)
    ));
}
