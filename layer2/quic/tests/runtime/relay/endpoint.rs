use crate::common::peer::udp;
use crate::common::routes;
use crate::common::suite::drive::{Step, WAIT, until};
use dope::core::dope_sys::io::reactor::event::{Reclaimed, Report as _};
use std::num::NonZero;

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
        io::datagram::{self, payload},
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::{accept, options::Options, tls::Pool},
    runtime::{
        endpoint::{self, config, server},
        mux::builder,
        receive, routing,
    },
    security::relay::{Key, Ticket},
};
use dope_test::harness::Executor;
use dope_test::{
    harness::{peer::udp::Socket, scenario::TIMEOUT},
    reclaim::Reports,
};
use o3::depot::capacity;
use o3::mem::raw::Storage;

use crate::common::{
    peer::Initial,
    recovery,
    retry::{BIND, Events},
    routing::{CONFIG, Capture},
    runtime::relay,
};

#[test]
fn bind_precedes_app() {
    use dope::{core::io::socket::install, manifold::app::creation, net::BindingError};
    use endpoint::BindError;
    use std::{
        io,
        net::{Ipv4Addr, UdpSocket},
    };

    let occupied = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).expect("reserve address");
    let address = occupied.local_addr().expect("reserved address");
    let tls = crate::common::peer::raw(0x38)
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
        let settings = Events::layout::<true>(2, payload::Len::fixed::<1200>(), plan.as_ref())
            .expect("driver configuration");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut report = Reports::new(settings, [Id::fixed::<0>()]);
        let mut calls = 0;
        let result = Executor(source, settings)
            .try_run(&mut report, |core, domains, seed| {
                let result = match plan.bind(Capture, core.driver(), routes(seed).0, domains) {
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
            })
            .expect("driver lifecycle");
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
    let (calls, bound) = attempt(Err("store"));
    assert_eq!((calls, bound.expect("bound server")), (1, Err("store")));
    drop(UdpSocket::bind(address).expect("address reclaimed after builder failure"));
    let (calls, bound) = attempt(Ok(()));
    assert_eq!(
        (calls, bound.expect("bound server").expect("application")),
        (1, address)
    );
}

#[test]
fn relay_socket_capacity() {
    let bind = routing::Single::new(BIND);
    let direct = endpoint::Plan::<0, receive::Copied>::new(CONFIG).expect("direct plan");
    let relay =
        endpoint::Plan::<0, receive::Copied>::for_socket(CONFIG, &bind).expect("relay plan");
    let baseline = config::Config::driver(settings::Datagram::fixed::<2, 1200>());
    let [direct, relay] = [&direct, &relay].map(|plan| {
        Needs::from_tree(plan)
            .expect("receive claims")
            .apply_exact(baseline)
            .expect("driver capacity")
            .receive()
            .buffer_len()
            .widen()
            .get()
    });
    assert_eq!(relay, direct + Ticket::LEN);

    let mut config = CONFIG;
    config.packet_buffer_bytes = 1199;
    assert!(matches!(
        endpoint::Plan::<0, receive::Copied>::for_socket(config, &bind),
        Err(config::Error::PacketBytes { got: 1199 }),
    ));
    let ipv6 = routing::Single::new("[::1]:0".parse().expect("IPv6 address"));
    for (bind, maximum) in [(&bind, 65_507_u32), (&ipv6, 65_527)] {
        config.packet_buffer_bytes = maximum - Ticket::LEN as u32;
        assert!(endpoint::Plan::<0, receive::Copied>::for_socket(config, bind).is_ok());
        for inner in [config.packet_buffer_bytes + 1, u16::MAX as u32] {
            config.packet_buffer_bytes = inner;
            assert!(endpoint::Plan::<0, receive::Copied>::new(config).is_ok());
            assert!(matches!(
                endpoint::Plan::<0, receive::Copied>::for_socket(config, bind),
                Err(config::Error::Extent(payload::ExtentError::TooLarge {
                    actual, maximum: limit,
                })) if actual.get() == inner as usize + Ticket::LEN
                    && u32::from(limit.get()) == maximum,
            ));
        }
    }

    let mut config = CONFIG;
    config.outgoing_bytes_capacity = 1 << 30;
    assert!(endpoint::Plan::<0, receive::Copied>::new(config).is_ok());
    assert!(matches!(
        endpoint::Plan::<0, receive::Copied>::for_socket(config, &bind),
        Err(config::Error::Capacity(builder::Error::Bytes { got, max }))
            if max == 1 << 30 && got == max + config.outgoing_capacity * Ticket::LEN,
    ));
    config.outgoing_bytes_capacity = usize::MAX;
    assert!(matches!(
        endpoint::Plan::<0, receive::Copied>::for_socket(config, &bind),
        Err(config::Error::OutgoingPrefix { packets, bytes, prefix })
            if packets == config.outgoing_capacity
                && bytes == usize::MAX
                && usize::from(prefix.get()) == Ticket::LEN,
    ));
}

#[test]
fn bind_rejects_framing() {
    let (identity, _) = crate::common::peer::raw(0x36).expect("identity");
    let source = identity.server().expect("server");
    let issuer = accept::Authority::new(source.clone(), Options::default()).expect("authority");
    let pool = Pool::new(issuer, NonZero::<usize>::MIN);
    let address = ([127, 0, 0, 1], 0).into();
    let bind = routing::Single::new(address);
    let direct = endpoint::Plan::<0, receive::Copied>::new(CONFIG).expect("direct plan");
    let relay =
        endpoint::Plan::<0, receive::Copied>::for_socket(CONFIG, &bind).expect("relay plan");
    let owned = server::Plan::<0, receive::Copied>::new(
        routing::Single::new(address),
        source,
        Options::default(),
        CONFIG,
    )
    .expect("owned relay plan");
    let settings = Events::layout::<true>(2, payload::Len::fixed::<1200>(), owned.as_ref())
        .expect("driver configuration");
    Executor((), settings)
        .try_clean(|core, domains, seed| {
            let route = routes(seed).0;
            assert!(matches!(
                direct.bind(bind, &pool, Capture, core.driver(),route,domains),
                Err(endpoint::BindError::Framing { plan: None, socket: Some((prefix, _)) })
                    if usize::from(prefix.extent().get()) == Ticket::LEN,
            ));
        })
        .expect("direct retirement");
    Executor((), settings)
        .try_clean(|core, domains, seed| {
            let route = routes(seed).0;
            assert!(matches!(
                relay.bind(address, &pool, Capture, core.driver(),route,domains),
                Err(endpoint::BindError::Framing { plan: Some((prefix, _)), socket: None })
                    if usize::from(prefix.extent().get()) == Ticket::LEN,
            ));
        })
        .expect("relay retirement");
    Executor((),settings)
        .try_clean(|core, domains, seed| {
            let route = routes(seed).0;
            let ipv6 = routing::Single::new("[::1]:0".parse().expect("IPv6 address"));
            let plan_v6 =
                endpoint::Plan::<0, receive::Copied>::for_socket(CONFIG, &ipv6).expect("IPv6 plan");
            assert!(matches!(
                plan_v6.bind(routing::Single::new(address), &pool, Capture, core.driver(),route,domains),
                Err(endpoint::BindError::Framing {
                    plan: Some((_, expected)), socket: Some((_, actual)),
                }) if expected.get() == 65_527 && actual.get() == 65_507,
            ));
        }).expect("IPv6 retirement");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut report = Reports::new(settings, [Id::fixed::<0>()]);
    Executor(source, settings)
        .try_run(&mut report, |core, domains, seed| {
            let endpoint = owned
                .bind(Capture, core.driver(), routes(seed).0, domains)
                .expect("owned unsharded native UDP binding");
            assert!(endpoint.local_addr().port() != 0);
            assert_eq!(endpoint.len(), 0);
            stop.fire().expect("shutdown");
        })
        .expect("driver retirement");
    for event in report.events().expect("native ownership reports") {
        assert!(matches!(event, Reclaimed::Shutdown), "{event:?}");
    }
}

#[test]
fn owned_routes_start_app() {
    use routing::{LocalRoute as _, Socket as _};

    let address = ([127, 0, 0, 1], 0).into();
    let count = routing::Count::try_from(2).expect("two shards");
    for relay in [false, true] {
        let mode = (routing::Direct, routing::Classic);
        let group = if relay {
            routing::Group::bind_relay(address, count, mode)
        } else {
            routing::Group::bind_lb(address, count, mode)
        };
        if let Err(datagram::Error::Unsupported {
            address: actual,
            plan,
        }) = group
        {
            assert_eq!(std::env::consts::OS, "macos");
            assert_eq!(actual, address);
            assert_eq!(plan.count().encode(), count.get());
            assert_eq!(plan.prefix().is_some(), relay);
            continue;
        }
        let group = group.expect("routing group");
        let mut sockets = Storage::new(());
        let mut bindings = group.bindings(sockets.clear()).inspect(|binding| {
            assert_eq!(
                binding
                    .route()
                    .prefix()
                    .map(|prefix| usize::from(prefix.extent().get())),
                relay.then_some(Ticket::LEN),
            );
        });
        let first = server::Plan::<0, receive::Copied>::new(
            bindings.next().expect("first binding"),
            crate::common::peer::raw(0x38)
                .expect("identity")
                .0
                .server()
                .expect("server TLS"),
            Options::default(),
            CONFIG,
        )
        .expect("first plan")
        .with_early(capacity::Limit::fixed::<64>());
        let second = server::Plan::<1, receive::Copied>::new(
            bindings.next().expect("second binding"),
            crate::common::peer::raw(0x39)
                .expect("identity")
                .0
                .server()
                .expect("server TLS"),
            Options::default(),
            CONFIG,
        )
        .expect("second plan");
        let settings = Events::layout::<true>(
            2,
            payload::Len::fixed::<1200>(),
            &(first.as_ref(), second.as_ref()),
        )
        .expect("driver configuration");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut report = Reports::new(settings, [Id::fixed::<0>(), Id::fixed::<1>()]);
        let received = Executor(source, settings)
            .try_run(&mut report, |core, [d0, d1]: &mut [_; 2], seed| {
                let seeds = routes(seed);
                let (first, second) = {
                    let driver = core.driver();
                    let first = first
                        .bind(Capture, driver, seeds.0, d0)
                        .expect("owned routed application");
                    let second = second
                        .bind(Capture, driver, seeds.1, d1)
                        .expect("owned routed idle");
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
                let wire = relay::frame(ticket, &initial).expect("Initial framing");
                udp::send(&sender, first.local_addr(), &wire).expect("send external Initial");
                let received = session::PROPAGATE
                    .run(core, first, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        until(app, bound, WAIT, |Step(endpoint, _)| {
                            let handle = endpoint.sole()?;
                            let (_, _, view) = endpoint.inspect(handle).expect("live opening");
                            let opening = view.output().lifecycle.state.is_opening();
                            Some(opening)
                        })
                        .expect("native receive progress")
                    })
                    .expect("owned endpoint retirement");
                drop(second);
                stop.fire().expect("shutdown");
                received
            })
            .expect("driver retirement");
        assert!(received, "Initial admission with relay={relay}");
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        for event in report.into_events().expect("native ownership reports") {
            teardown.report(event);
        }
        teardown.verify().expect("native receive retirement");
    }
}
