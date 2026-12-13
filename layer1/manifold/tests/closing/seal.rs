use {
    crate::common::manifold::listener::{
        finish::{seal, teardown::Teardown},
        trace::One,
    },
    dope_core::{
        driver::route::{FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
        executor::{drain, session::PROPAGATE},
        io::socket::Backlog,
    },
    dope_manifold::{
        app::env::{Bundle, quota::PerIp},
        network::{
            listener::{self, topology},
            wire::Identity,
        },
        timing::Throughput,
    },
    dope_net::tcp::Tcp,
    dope_runtime::{random::HashState, shutdown},
    dope_test::{
        harness::{Executor, observe::Trace, peer::Peer},
        reclaim::Reports,
    },
    o3::base::time::Positive,
    std::{
        io::{self, Read as _},
        net::TcpStream,
        ops::ControlFlow,
        time::Duration,
    },
};

#[test]
fn drains_existing() {
    for per_ip in [None, Some(PerIp::fixed::<4>())] {
        let mut config = One::config();
        config.connections = Capacity::fixed::<4>();
        config.backlog = Backlog::fixed::<2>();
        config.per_ip = per_ip;
        let settings = Teardown::try_config(config.connections).expect("listener settings");
        let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let (source, trigger) = shutdown::Pair::new().expect("shutdown pair").split();
        let (addr, [before, after]) = Executor(source, settings)
            .try_run(&mut reports, |core, domains, seed| {
                let hash = HashState::new(core.driver(), listener::Domain::DEFAULT);
                let install =
                    topology::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                        config, Identity,
                    );
                let writes = Trace::new();
                let app = seal::App::new(&writes);
                let watch = listener::Watch::new();
                let prepared = install
                    .prepare::<_, _, _>(hash, core.driver(), crate::common::route(seed))
                    .expect("install listener");
                let listener = prepared
                    .build(app, &watch, core.driver(), domains)
                    .expect("install listener");
                let addr = listener.local_addr();
                let mut queued = None;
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
                            peer.write_all(b"b").expect("after seal");
                            peer.read_exact(&mut byte)
                                .expect("retained connection reply");
                            assert_eq!(byte, *b"b");
                            assert_eq!(peer.read(&mut byte).expect("EOF"), 0);
                        },
                        |peer| {
                            PROPAGATE
                                .run(
                                    core,
                                    seal::Host {
                                        listener,
                                        addr: &addr,
                                        queued: &mut queued,
                                    },
                                    Duration::from_secs(2),
                                    |app| {
                                        let ControlFlow::Continue(report) = app
                                            .drive_drain((), Positive::from_secs::<5>(), seal::Idle)
                                            .expect("cooperative drain");
                                        assert!(
                                            report.into_parts().1 == drain::Outcome::Quiesced,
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
                (addr, queued.expect("drain began"))
            })
            .expect("finish executor");
        reports.assert_empty();
        let before = before.expect("queue before seal");
        let after = match after {
            Ok(peer) => Some(peer),
            Err(error) => {
                assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
                None
            }
        };
        for mut fresh in [Some(before), after].into_iter().flatten() {
            fresh
                .set_read_timeout(Some(Duration::from_secs(2)))
                .expect("fresh read timeout");
            let result = fresh.read(&mut [0]);
            assert!(
                matches!(&result, Ok(0))
                    || matches!(&result, Err(error)
                            if matches!(error.kind(),
                                io::ErrorKind::ConnectionReset
                                    | io::ErrorKind::ConnectionAborted)),
                "sealed backlog must close: {result:?}"
            );
        }
        let error = TcpStream::connect_timeout(&addr, Duration::from_secs(2))
            .err()
            .expect("retired listener");
        assert_eq!(
            error.kind(),
            io::ErrorKind::ConnectionRefused,
            "sealed listener connect"
        );
    }
}
