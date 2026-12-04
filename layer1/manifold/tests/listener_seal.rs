pub mod common;

use {
    common::manifold::listener::{
        finish::{seal, teardown::Teardown},
        trace::One,
    },
    dope_core::driver::{
        life::{creation::Attempt, domain::Teardown},
        route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
    },
    dope_manifold::{
        app::env::{Bundle, quota::PerIp},
        network::{listener, wire::Identity},
        timing::Throughput,
    },
    dope_net::tcp::Tcp,
    dope_runtime::{
        executor::{self, drain, session::Completion},
        random::HashState,
        shutdown,
    },
    dope_test::{
        harness::{observe::Trace, peer::Peer},
        reclaim::Reports,
        scope::Run,
    },
    o3::base::time::Positive,
    std::{
        io::{self, Read as _},
        net::TcpStream,
        time::Duration,
    },
};

#[test]
fn drains_existing() {
    for per_ip in [None, Some(PerIp::fixed::<4>())] {
        let mut config = One::config();
        config.connections = Capacity::fixed::<4>();
        config.per_ip = per_ip;
        let settings = Teardown::try_config(config.connections).expect("listener settings");
        let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut attempt = Attempt::new();
        let build = executor::Build::try_build(source, &mut attempt, settings);
        build
            .as_ref()
            .map_err(|error| error.kind())
            .expect("create executor");
        {
            let mut teardown = Teardown::default();
            executor::enter(
                build.ok().expect("executor"),
                &mut teardown,
                (),
                Run::new(|_, mut session| {
                    let hash = HashState::new(&session.driver(), listener::Domain::DEFAULT);
                    let install =
                        listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                            config, Identity,
                        );
                    let writes = Trace::new();
                    let app = seal::App::new(&writes);
                    let watch = listener::Watch::new();
                    let prepared = install
                        .prepare::<_, _, _>(hash, &mut session.driver())
                        .expect("install listener");
                    let listener = prepared
                        .build(app, &watch, &mut session.driver())
                        .expect("install listener");
                    let addr = listener.local_addr();
                    let mut finish = Completion::new();
                    Peer::at(addr)
                        .with(
                            move |peer| {
                                let mut byte = [0];
                                peer.write_all(b"a").expect("before seal");
                                peer.read_exact(&mut byte).expect("reply");
                                assert_eq!(byte, *b"a");
                                trigger.fire().expect("begin drain");
                                peer.read_exact(&mut byte).expect("seal notice");
                                assert_eq!(byte, *b"s");
                                match TcpStream::connect_timeout(&addr, Duration::from_secs(2)) {
                                    Ok(mut fresh) => {
                                        fresh
                                            .set_read_timeout(Some(Duration::from_secs(2)))
                                            .expect("fresh read timeout");
                                        let result = fresh.read(&mut byte);
                                        assert!(
                                            matches!(&result, Ok(0))
                                                || matches!(&result, Err(error)
                                                    if matches!(error.kind(),
                                                        io::ErrorKind::ConnectionReset
                                                            | io::ErrorKind::ConnectionAborted)),
                                            "sealed backlog must close: {result:?}"
                                        );
                                    }
                                    Err(error) => assert_eq!(
                                        error.kind(),
                                        io::ErrorKind::ConnectionRefused,
                                        "sealed listener connect"
                                    ),
                                }
                                peer.write_all(b"b").expect("after seal");
                                peer.read_exact(&mut byte)
                                    .expect("retained connection reply");
                                assert_eq!(byte, *b"b");
                                assert_eq!(peer.read(&mut byte).expect("EOF"), 0);
                            },
                            |peer| {
                                session
                                    .with_quiesce(
                                        &mut finish,
                                        seal::Host { listener },
                                        Duration::from_secs(2),
                                        |app| {
                                            let report = app
                                                .run_drain(Positive::from_secs::<5>())
                                                .expect("cooperative drain");
                                            assert!(
                                                report.outcome() == drain::Outcome::Quiesced,
                                                "existing connection drains cooperatively"
                                            );
                                        },
                                    )
                                    .expect("finish listener");
                                let writes = writes.values().expect("output observations");
                                assert!(
                                    matches!(&*writes, [Ok(()), Ok(()), Ok(())]),
                                    "prefix writes: {writes:?}"
                                );
                                peer.finish().expect("peer result");
                            },
                        )
                        .expect("peer script");
                }),
                |event| reports.push(event),
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("finish executor");
        }
        assert!(reports.events().expect("reclaimed events").is_empty());
    }
}
