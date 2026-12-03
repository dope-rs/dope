pub mod common;

use std::{num::NonZero, time::Duration};

use dope::{
    core::{
        driver::{
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::{Reclaimed, Report as _, datagram::payload},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{accept, options::Options, tls::servers},
    runtime::{
        endpoint::{self, config, owner::pool, server},
        mux::builder,
        receive, routing,
    },
    security::relay::{Key, Ticket},
};
use dope_test::{
    harness::{peer::udp::Socket, scenario::TIMEOUT},
    reclaim::Reports,
};

use common::{
    peer::Initial,
    recovery,
    runtime::relay,
    routing::{CONFIG, Capture},
};

#[test]
fn bind_precedes_app() {
    use dope::{core::io::socket::install, manifold::app::creation, net::BindingError};
    use endpoint::BindError;
    use std::{io, net::{Ipv4Addr, UdpSocket}};

    let occupied = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("reserve address");
    let address = occupied.local_addr().expect("reserved address");
    let tls = common::peer::raw(0x38)
        .expect("identity")
        .0
        .server()
        .expect("server TLS");
    let attempt = |app: Result<(), &'static str>| {
        let plan = server::Plan::<0, receive::Copied>::new(
            address,
            tls.clone(),
            Options::default(),
            CONFIG,
        )
        .expect("server plan");
        let settings = Needs::from_tree(plan.as_ref())
            .expect("claims")
            .apply_exact(config::Config::driver(
                settings::Datagram::fixed::<2, 1200>(),
            ))
            .expect("driver configuration");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let runtime = recovery::executor(source, settings);
        let mut report = Reports::new(settings, [Id::fixed::<0>()]);
        let mut calls = 0;
        let returned = runtime.run(
            (),
            (),
            |(), _, core| {
                let result = match plan.bind(Capture, core.driver()) {
                    Err(error) => Err(error),
                    Ok(endpoint) => {
                        calls += 1;
                        assert!(matches!(UdpSocket::bind(address),
                            Err(error) if error.kind() == io::ErrorKind::AddrInUse));
                        Ok(match app {
                            Ok(()) => Ok(endpoint.local_addr()),
                            Err(cause) => Err(cause),
                        })
                    }
                };
                stop.fire().expect("shutdown");
                result
            },
            &mut report,
        );
        let result = match returned {
            Ok(result) => result,
            Err(error) => panic!("driver lifecycle: {:?}", error.cause()),
        };
        for event in report.events().expect("native ownership reports") {
            assert!(matches!(event, Reclaimed::Shutdown), "{event:?}");
        }
        (calls, result)
    };

    assert!(matches!(attempt(Err("store")), (0, Err(BindError::Datagram(
        creation::Error::Binding(BindingError::Bootstrap(install::Error::System {
            operation: install::Operation::Bind, fault,
        }))
    ))) if io::Error::from_raw_os_error(fault.code().get()).kind() == io::ErrorKind::AddrInUse));
    drop(occupied);
    assert!(matches!(attempt(Err("store")), (1, Ok(Err("store")))));
    drop(UdpSocket::bind(address).expect("address reclaimed after builder failure"));
    let (calls, bound) = attempt(Ok(()));
    assert_eq!(
        (calls, bound.expect("bound server").expect("application")),
        (1, address)
    );
}

#[test]
fn extent_keeps_capacity() {
    let bind = routing::Single::new(([127, 0, 0, 1], 0).into());
    let direct = endpoint::Plan::<0, receive::Copied>::new(CONFIG).expect("direct plan");
    let relay = endpoint::Plan::<0, receive::Copied>::single(CONFIG, &bind).expect("relay plan");
    let baseline = config::Config::driver(settings::Datagram::fixed::<2, 1200>());
    let direct = Needs::from_tree(&direct)
        .expect("direct claims")
        .apply_exact(baseline)
        .expect("direct driver");
    let relay = Needs::from_tree(&relay)
        .expect("relay claims")
        .apply_exact(baseline)
        .expect("relay driver");
    assert_eq!(
        relay.receive().buffer_len().widen().get(),
        direct.receive().buffer_len().widen().get() + Ticket::LEN,
    );
}

#[test]
fn extent_precedes_bind() {
    let bind = routing::Single::new(([127, 0, 0, 1], 0).into());
    let mut config = CONFIG;
    config.packet_buffer_bytes = 1199;
    assert!(matches!(
        endpoint::Plan::<0, receive::Copied>::single(config, &bind),
        Err(config::Error::PacketBytes { got: 1199 }),
    ));
    for (address, maximum) in [
        (([127, 0, 0, 1], 0).into(), 65_507_u32),
        ("[::1]:0".parse().expect("IPv6 address"), 65_527),
    ] {
        let bind = routing::Single::new(address);
        config.packet_buffer_bytes = maximum - Ticket::LEN as u32;
        assert!(endpoint::Plan::<0, receive::Copied>::single(config, &bind).is_ok());
        for inner in [config.packet_buffer_bytes + 1, u16::MAX as u32] {
            config.packet_buffer_bytes = inner;
            assert!(endpoint::Plan::<0, receive::Copied>::new(config).is_ok());
            assert!(matches!(
                endpoint::Plan::<0, receive::Copied>::single(config, &bind),
                Err(config::Error::Extent(payload::ExtentError::TooLarge {
                    actual, maximum: limit,
                })) if actual.get() == inner as usize + Ticket::LEN
                    && u32::from(limit.get()) == maximum,
            ));
        }
    }
}

#[test]
fn budget_charges_prefixes() {
    let bind = routing::Single::new(([127, 0, 0, 1], 0).into());
    let mut config = CONFIG;
    config.outgoing_bytes_capacity = 1 << 30;
    assert!(endpoint::Plan::<0, receive::Copied>::new(config).is_ok());
    assert!(matches!(
        endpoint::Plan::<0, receive::Copied>::single(config, &bind),
        Err(config::Error::Capacity(builder::Error::Bytes { got, max }))
            if max == 1 << 30 && got == max + config.outgoing_capacity * Ticket::LEN,
    ));
    config.outgoing_bytes_capacity = usize::MAX;
    assert!(matches!(
        endpoint::Plan::<0, receive::Copied>::single(config, &bind),
        Err(config::Error::OutgoingPrefix { packets, bytes, prefix })
            if packets == config.outgoing_capacity
                && bytes == usize::MAX
                && usize::from(prefix.get()) == Ticket::LEN,
    ));
}

#[test]
fn bind_rejects_framing() {
    let (identity, _) = common::peer::raw(0x36).expect("identity");
    let source = identity.server().expect("server");
    let issuer = accept::Authority::new(source.clone(), Options::default()).expect("authority");
    let pool = servers::Pool::<0>::new(issuer, NonZero::<usize>::MIN);
    let address = ([127, 0, 0, 1], 0).into();
    let bind = routing::Single::new(address);
    let direct = endpoint::Plan::<0, receive::Copied>::new(CONFIG).expect("direct plan");
    let relay = endpoint::Plan::<0, receive::Copied>::single(CONFIG, &bind).expect("relay plan");
    let owned = server::Plan::<0, receive::Copied>::single(
        routing::Single::new(address),
        source,
        Options::default(),
        CONFIG,
    )
    .expect("owned relay plan");
    let settings = Needs::from_tree(owned.as_ref())
        .expect("claims")
        .apply_exact(config::Config::driver(
            settings::Datagram::fixed::<2, 1200>(),
        ))
        .expect("driver configuration");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let runtime = recovery::executor(source, settings);
    let mut report = Reports::new(settings, [Id::fixed::<0>()]);
    runtime
        .run(
            (),
            (),
            |(), _, core| {
                let driver = core.driver();
                assert!(matches!(
                    pool::Binding::new(&pool).bind_single(bind, Capture, direct, driver),
                    Err(endpoint::BindError::Framing { plan: None, socket: Some((prefix, _)) })
                        if usize::from(prefix.extent().get()) == Ticket::LEN,
                ));
                assert!(matches!(
                    pool::Binding::new(&pool).bind(address, Capture, relay, driver),
                    Err(endpoint::BindError::Framing { plan: Some((prefix, _)), socket: None })
                        if usize::from(prefix.extent().get()) == Ticket::LEN,
                ));
                let ipv6 = routing::Single::new("[::1]:0".parse().expect("IPv6 address"));
                let plan_v6 =
                    endpoint::Plan::<0, receive::Copied>::single(CONFIG, &ipv6).expect("IPv6 plan");
                assert!(matches!(
                    pool::Binding::new(&pool).bind_single(
                        routing::Single::new(address), Capture, plan_v6, driver,
                    ),
                    Err(endpoint::BindError::Framing {
                        plan: Some((_, expected)), socket: Some((_, actual)),
                    }) if expected.get() == 65_527 && actual.get() == 65_507,
                ));
                let endpoint = owned
                    .bind(Capture, driver)
                    .expect("owned unsharded native UDP binding");
                assert!(endpoint.local_addr().port() != 0);
                assert_eq!(endpoint.len(), 0);
                stop.fire().expect("shutdown");
            },
            &mut report,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    for event in report.events().expect("native ownership reports") {
        assert!(matches!(event, Reclaimed::Shutdown), "{event:?}");
    }
}

#[test]
#[ignore = "requires native reuse-port routing"]
fn routed_rejects_framing() {
    let (identity, _) = common::peer::raw(0x37).expect("identity");
    let issuer = accept::Authority::new(identity.server().expect("server"), Options::default())
        .expect("authority");
    let pool = servers::Pool::<0>::new(issuer, NonZero::<usize>::MIN);
    let address = ([127, 0, 0, 1], 0).into();
    let count = routing::Count::try_from(2).expect("two shards");
    let mut relays =
        routing::Group::bind_relay(address, count).expect("relay routing group");
    let relayed = relays.split().next().expect("relay shard binding");
    let mut directs = routing::Group::bind(address, count).expect("direct routing group");
    let direct = directs.split().next().expect("direct shard binding");
    let plain = endpoint::Plan::<0, receive::Copied>::new(CONFIG).expect("direct plan");
    let routed =
        endpoint::Plan::<0, receive::Copied>::routed(CONFIG, &relayed).expect("routed relay plan");
    let settings = Needs::from_tree(&routed)
        .expect("claims")
        .apply_exact(config::Config::driver(
            settings::Datagram::fixed::<2, 1200>(),
        ))
        .expect("driver configuration");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let runtime = recovery::executor(source, settings);
    let mut report = Reports::new(settings, [Id::fixed::<0>()]);
    runtime
        .run(
            (),
            (),
            |(), _, core| {
                let driver = core.driver();
                assert!(matches!(
                    pool::Binding::new(&pool).bind_routed(
                        relayed, Capture, plain, driver,
                    ),
                    Err(endpoint::BindError::Framing { plan: None, socket: Some((prefix, _)) })
                        if usize::from(prefix.extent().get()) == Ticket::LEN,
                ));
                assert!(matches!(
                    pool::Binding::new(&pool).bind_routed(
                        direct, Capture, routed, driver,
                    ),
                    Err(endpoint::BindError::Framing { plan: Some((prefix, _)), socket: None })
                        if usize::from(prefix.extent().get()) == Ticket::LEN,
                ));
                stop.fire().expect("shutdown");
            },
            &mut report,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    for event in report.events().expect("native ownership reports") {
        assert!(matches!(event, Reclaimed::Shutdown), "{event:?}");
    }
}

#[test]
#[ignore = "requires native reuse-port routing"]
fn owned_routes_start_app() {
    let address = ([127, 0, 0, 1], 0).into();
    let count = routing::Count::try_from(2).expect("two shards");
    let mut opened = [false; 2];
    for relay in [false, true] {
        let mut group = if relay {
            routing::Group::bind_relay(address, count)
        } else {
            routing::Group::bind(address, count)
        }
        .expect("routing group");
        let mut bindings = group.split();
        let first = server::Plan::<0, receive::Copied>::routed(
            bindings.next().expect("first binding"),
            common::peer::raw(0x38)
                .expect("identity")
                .0
                .server()
                .expect("server TLS"),
            Options::default(),
            CONFIG,
        )
        .expect("first plan");
        let second = server::Plan::<1, receive::Copied>::routed(
            bindings.next().expect("second binding"),
            common::peer::raw(0x39)
                .expect("identity")
                .0
                .server()
                .expect("server TLS"),
            Options::default(),
            CONFIG,
        )
        .expect("second plan");
        let settings = Needs::from_tree(&(first.as_ref(), second.as_ref()))
            .expect("claims")
            .apply_exact(config::Config::driver(
                settings::Datagram::fixed::<2, 1200>(),
            ))
            .expect("driver configuration");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let runtime = recovery::executor(source, settings);
        let mut report = Reports::new(settings, [Id::fixed::<0>(), Id::fixed::<1>()]);
        let returned = runtime.run(
            (),
            (),
            |(), _, core| {
                let (first, second) = {
                    let driver = core.driver();
                    let first = first
                        .bind(Capture, driver)
                        .expect("owned routed application");
                    let second = second.bind(Capture, driver).expect("owned routed idle");
                    (first, second)
                };
                assert_eq!(first.local_addr(), second.local_addr());
                let sender = Socket::bind(address).expect("external peer");
                let ticket = relay.then(|| {
                    Key::try_new()
                        .expect("ticket key")
                        .issue(0, sender.local_addr().expect("peer address"))
                });
                let initial = Initial::new(
                    &[0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa5, 0xa4],
                    &[0x42; 8],
                    0,
                )
                .seal(&[0])
                .expect("external Initial");
                let wire =
                    relay::frame(ticket, &initial).expect("Initial framing");
                assert_eq!(
                    sender
                        .send_to(&wire, first.local_addr())
                        .expect("send external Initial"),
                    wire.len(),
                );
                let received = session::Session::run_for(core, first, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    loop {
                        let mut turn = app.turn(bound).expect("native receive progress");
                        if let Some((endpoint, _)) = turn.step() {
                            if let Some(handle) = endpoint.sole() {
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("live opening");
                                let opening = view.is_opening();
                                let _ = turn.finish().expect("finish opening observation");
                                break opening;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("native receive wait");
                    }
                })
                .expect("owned endpoint retirement");
                drop(second);
                stop.fire().expect("shutdown");
                received
            },
            &mut report,
        );
        opened[usize::from(relay)] = match returned {
            Ok(received) => received,
            Err(error) => panic!("driver retirement: {:?}", error.cause()),
        };
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        for event in report.into_events().expect("native ownership reports") {
            teardown.report(event);
        }
        teardown.verify().expect("native receive retirement");
    }
    assert_eq!(opened, [true, true], "direct and relayed Initial admission");
}
