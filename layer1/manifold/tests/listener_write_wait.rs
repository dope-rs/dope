pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{
    iter,
    net::Shutdown,
    time::{self, Duration},
};

use common::manifold::listener::defer::{
    preamble::{self, FRAMES, HANDSHAKE, PREFIX},
    script::{self, BODY_LEN},
};
use dope_core::executor::session::PROPAGATE;
use dope_core::{
    driver::{
        route::{self, FrameworkTag, KeyTag, Tag, kind, table::conn::Capacity},
        settings::claim::Needs,
    },
    io::socket::{self, option},
};
use dope_manifold::network::wire::{Identity, domain};
use dope_manifold::{
    app::{env::Bundle, receive},
    network::listener::{self, config, topology},
    timing::Throughput,
};
use dope_net::{
    link::egress,
    tcp::{StreamConfig, Tcp},
};
use dope_runtime::random;
use dope_test::harness::Executor;
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::{
        GUARD,
        peer::{self, Peer},
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};

fn preamble(event: preamble::Event<'_>) {
    match event {
        preamble::Event::Write(result) => result.expect("preamble wire write"),
        preamble::Event::Input { expected, actual } => assert_eq!(actual, expected),
        preamble::Event::Consumed { expected, actual } => assert_eq!(actual, expected),
        preamble::Event::Enqueued(result) => {
            assert!(matches!(result, Ok(())))
        }
        preamble::Event::Chunk(bytes) => assert!(!bytes.is_empty()),
        preamble::Event::Eof(_) => {}
    }
}

#[test]
fn reports_early_frames() {
    let gate = Gate::new();
    let layout = topology::Layout::<KeyTag<0>, receive::Borrowed>::new(Capacity::fixed::<16>());
    let runtime = Needs::from_tree(&layout)
        .expect("listener layout")
        .resolve::<Throughput>()
        .expect("listener settings");
    let mut reports = Reports::new(runtime, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    Executor((), runtime)
        .try_run(&mut reports, |core| {
            let config = config::Prepared {
                connections: Capacity::fixed::<16>(),
                direct_flights: 1.into(),
                bind: ([127, 0, 0, 1], 0).into(),
                backlog: socket::Backlog::fixed::<128>(),
                stream: Default::default(),
                per_ip: None,
                transport: Default::default(),
                egress: Default::default(),
            };
            let install = listener::Install::<
                KeyTag<0>,
                Bundle<Tcp, preamble::Preamble<_>, Throughput>,
                _,
            >::new(
                config,
                domain::Local::new(preamble::Runtime(preamble, false)),
            );
            let hash = random::HashState::new(
                core.driver(),
                listener::Domain::for_listener(<KeyTag<0> as route::App>::ID.raw()),
            );
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, core.driver())
                .expect("native preparation");
            let native = prepared
                .build(
                    preamble::App {
                        frames: FRAMES,
                        gate: gate.clone(),
                        observe: preamble,
                    },
                    &watch,
                    core.driver(),
                )
                .expect("native preparation");
            let addr = native.local_addr();
            PROPAGATE
                .run_for(core, native, Duration::from_secs(2), |app| {
                    Peer::at(addr)
                        .with(
                            |stream| {
                                stream.write_all(HANDSHAKE)?;
                                Peer::try_read_all(stream)
                            },
                            |peer| {
                                fibers::TEST
                                    .try_wait(app, &gate, 1)
                                    .expect("drive progress");
                                let got = peer
                                    .finish()
                                    .expect("finish client peer")
                                    .expect("client peer failed");
                                let want: Vec<u8> = FRAMES
                                    .iter()
                                    .flat_map(|frame| {
                                        iter::once(PREFIX).chain(frame.iter().copied())
                                    })
                                    .collect();
                                assert_eq!(got, want);
                            },
                        )
                        .expect("spawn handshake peer");
                })
                .expect("application lifecycle");
        })
        .expect("native lifecycle");
    reports.assert_empty();
}

#[test]
fn recycle_resumes_waiter() {
    let setting = option::Buffer::try_from(1024_usize).expect("socket buffer size");
    let done = Gate::new();
    let deferred = Gate::new();
    let closed = Gate::new();
    let layout = topology::Layout::<KeyTag<0>, receive::Borrowed>::new(Capacity::fixed::<4>());
    let runtime = Needs::from_tree(&layout)
        .expect("listener layout")
        .resolve::<Throughput>()
        .expect("listener settings");
    let mut reports = Reports::new(runtime, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    Executor((), runtime)
        .try_run(&mut reports, |core| {
            let config = config::Prepared {
                connections: Capacity::fixed::<4>(),
                direct_flights: 2.into(),
                bind: ([127, 0, 0, 1], 0).into(),
                backlog: socket::Backlog::fixed::<128>(),
                stream: StreamConfig {
                    send_buffer_size: Some(setting),
                    no_delay: Some(option::Switch::On),
                    ..Default::default()
                },
                per_ip: None,
                transport: Default::default(),
                egress: egress::Config::shared(egress::Credit::fixed::<0, 0>()),
            };
            let install = listener::Install::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>, _>::new(
                config, Identity,
            );
            let hash = random::HashState::new(
                core.driver(),
                listener::Domain::for_listener(<KeyTag<0> as route::App>::ID.raw()),
            );
            let watch = listener::Watch::new();
            let prepared = install
                .prepare::<_, _, _>(hash, core.driver())
                .expect("native preparation");
            let native = prepared
                .build(
                    script::App {
                        done: done.clone(),
                        deferred: deferred.clone(),
                        closed: closed.clone(),
                    },
                    &watch,
                    core.driver(),
                )
                .expect("native preparation");
            let addr = native.local_addr();
            PROPAGATE
                .run_for(core, native, Duration::from_secs(2), |app| {
                    let peers = [(); 2].map(|()| {
                        let peer = Peer::at(addr).try_connect().expect("connect peer");
                        peer.set_nodelay(true).expect("peer nodelay");
                        peer.write_wait(Some(GUARD)).expect("peer write timeout");
                        peer.write_all(b"open").expect("open wire");
                        peer.shutdown(Shutdown::Write).expect("peer half-close");
                        peer.nonblock(true);
                        peer
                    });
                    fibers::TEST
                        .try_wait(app, &done, 2)
                        .expect("drive progress");
                    let third = Peer::at(addr).try_connect().expect("third peer");
                    third.set_nodelay(true).expect("peer nodelay");
                    third.write_wait(Some(GUARD)).expect("peer write timeout");
                    third.write_all(b"open").expect("open wire");
                    third.shutdown(Shutdown::Write).expect("peer half-close");
                    third.nonblock(true);
                    fibers::TEST
                        .try_wait(app, &deferred, 1)
                        .expect("drive progress");
                    assert_eq!(done.hits(), 2);
                    for peer in peers {
                        let started = time::Instant::now();
                        let mut received = 0;
                        let mut bytes = [0; 4096];
                        loop {
                            assert!(started.elapsed() < GUARD, "peer drain timeout");
                            match peer.read(&mut bytes) {
                                Ok(0) => break,
                                Ok(count) => received += count,
                                Err(error) => {
                                    assert!(
                                        matches!(error, peer::Error::Syscall(error)
                                if error.is_block() || error.is_intr()),
                                        "read peer: {error:?}"
                                    );
                                    app.drive(fibers::Yield::new()).expect("drive peer");
                                }
                            }
                        }
                        assert_eq!(received, BODY_LEN + 1);
                    }
                    fibers::TEST
                        .try_wait(app, &done, 3)
                        .expect("drive progress");
                    fibers::TEST
                        .try_wait(app, &closed, 2)
                        .expect("drive progress");
                    let fourth = Peer::at(addr).try_connect().expect("fourth peer");
                    fourth.set_nodelay(true).expect("peer nodelay");
                    fourth.write_wait(Some(GUARD)).expect("peer write timeout");
                    fourth.write_all(b"open").expect("open wire");
                    fourth.shutdown(Shutdown::Write).expect("peer half-close");
                    fourth.nonblock(true);
                    fibers::TEST
                        .try_wait(app, &done, 4)
                        .expect("drive progress");
                    assert_eq!(deferred.hits(), 1);
                    for peer in [third, fourth] {
                        let started = time::Instant::now();
                        let mut received = 0;
                        let mut bytes = [0; 4096];
                        loop {
                            assert!(started.elapsed() < GUARD, "peer drain timeout");
                            match peer.read(&mut bytes) {
                                Ok(0) => break,
                                Ok(count) => received += count,
                                Err(error) => {
                                    assert!(
                                        matches!(error, peer::Error::Syscall(error)
                                if error.is_block() || error.is_intr()),
                                        "read peer: {error:?}"
                                    );
                                    app.drive(fibers::Yield::new()).expect("drive peer");
                                }
                            }
                        }
                        assert_eq!(received, BODY_LEN + 1);
                    }
                    fibers::TEST
                        .try_wait(app, &closed, 4)
                        .expect("drive progress");
                })
                .expect("application lifecycle");
        })
        .expect("native lifecycle");
    reports.assert_empty();
}
