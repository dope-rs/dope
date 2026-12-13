use crate::common::peer;
use crate::common::recovery;
use crate::common::retry;
use crate::common::suite::drive::ACK_TICK;
use crate::common::suite::peers::tls;
use capture::Capture;
use capture::Events;
use capture::Observed;
use dope::core::driver::route::Id;
use dope::core::driver::schedule::clock::Deadline;
use dope::core::executor::{drive, session};
use dope::manifold::network::datagram;
use dope::runtime::shutdown;
use dope_quic::conn::life::options::Options;
use dope_quic::proto::param;
use dope_quic::runtime::endpoint::config::Config;
use dope_quic::runtime::endpoint::server;
use dope_quic::runtime::endpoint::{self, client};
use dope_quic::runtime::receive;
use dope_test::harness::scenario::TIMEOUT;
use dope_test::harness::{Executor, GUARD};
use dope_test::quic::{Lane, Oracle};
use load::Load;
use load::{Fairness, Packets};
use std::cell::Cell;
use std::mem;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use crate::common::runtime::loopback::{
    APPLICATION_PAYLOAD, App, CLIENT_ROUTE, ENDPOINT, SATURATED_DATAGRAMS, SERVER_ROUTE, capture,
    load,
};

#[test]
fn saturated_progress() {
    for (lane, bytes) in [(Lane::Plain, 3600), (Lane::Gso, 3600), (Lane::Gso, 1200)] {
        let endpoint = Config {
            outgoing_bytes_capacity: bytes,
            packet_buffer_bytes: 1200,
            ..ENDPOINT
        };
        let (active, [server, client]) = {
            let want_gso = lane.is_gso();
            let (signing, key) = peer::raw(0x39).expect("raw identity");
            let identity = signing.server().expect("server TLS");
            let params = param::Set::builder()
                .idle_ms(30_000)
                .datagram(Some(65_535))
                .try_build()
                .expect("fixture transport parameters");
            let options = Options::try_from(params.clone())
                .expect("fixture connection options must be valid");
            let srv_net = Observed::default();
            let cli_net = Observed::default();
            let (source, stop) = shutdown::Pair::new()
                .expect("shutdown pair capacity must be available")
                .split();
            let stop = Rc::new(Cell::new(Some(stop)));
            let srv_plan = server::Plan::<SERVER_ROUTE, receive::Copied>::new(
                "127.0.0.1:0"
                    .parse::<SocketAddr>()
                    .expect("loopback wildcard server address must parse"),
                identity,
                options,
                endpoint,
            )
            .expect("loopback server resources must form an endpoint plan");
            let srv_plan = if want_gso && datagram::GSO_LIMITS.is_some() {
                srv_plan.enable_gso().expect("server startup segmentation")
            } else {
                srv_plan
            };
            let cli_plan = client::Plan::<CLIENT_ROUTE>::new(
                "127.0.0.1:0"
                    .parse::<SocketAddr>()
                    .expect("loopback wildcard client address must parse"),
                endpoint,
            )
            .expect("loopback client resources must form an endpoint plan");
            let claims = (srv_plan.as_ref(), cli_plan.as_ref());
            let config = retry::Events::settings(128, claims)
                .expect("composed endpoint claims must fit the driver baseline");
            let mut teardown =
                recovery::Teardown::new([Id::fixed::<SERVER_ROUTE>(), Id::fixed::<CLIENT_ROUTE>()]);
            let output = Executor(source, config)
                .try_run(&mut teardown, |core, [d0, d1]: &mut [_; 2], seed| {
                    use crate::common::routes;
                    let seeds = routes(seed);
                    let srv_log = Rc::new(Events::default());
                    let cli_log = Rc::new(Events::default());
                    let elapsed = Rc::new(Cell::new(false));
                    let fair = Rc::new(Fairness::saturated().expect("saturated scenario"));
                    let start = core.driver_ref().clock().now();
                    let mut at = Deadline::from(start);
                    let timeout = at.try_add(TIMEOUT).expect("fixture deadline range");
                    let app = {
                        let driver = core.driver();
                        let socket = srv_plan
                            .prepare(driver, seeds.0, d0)
                            .expect("server plan must bind its capture and load driver");
                        let server = endpoint::Endpoint::new(
                            socket,
                            Capture {
                                events: Rc::clone(&srv_log),
                                stop: Rc::clone(&stop),
                                timed_out: Rc::clone(&elapsed),
                                fairness: Rc::clone(&fair),
                                network: srv_net.clone(),
                            },
                            endpoint::Run::new(Load {
                                fairness: Rc::clone(&fair),
                                credit: true,
                                pending: None,
                            }),
                        );
                        let auth = tls::client(key).expect("client TLS authority");
                        let client = cli_plan
                            .bind(
                                Capture {
                                    events: Rc::clone(&cli_log),
                                    stop: Rc::clone(&stop),
                                    timed_out: Rc::clone(&elapsed),
                                    fairness: Rc::clone(&fair),
                                    network: cli_net.clone(),
                                },
                                driver,
                                seeds.1,
                                d1,
                            )
                            .expect("client plan must bind its capture");
                        App {
                            server,
                            client,
                            connect: Some((auth, params)),
                            gso_active: (!want_gso).then_some(false),
                            timeout,
                        }
                    };

                    let active = session::PROPAGATE.run(
                        core,
                        app,
                        (at, TIMEOUT),
                        |app| {
                            let mut prior = 0;
                            let mut progress = Instant::now();
                            loop {
                                let received = fair.received.get();
                                if received != prior {
                                    prior = received;
                                    progress = Instant::now();
                                } else if progress.elapsed() >= GUARD {
                                    return Err(drive::Error::Timeout);
                                }
                                match app.turn(at)?.wait(at, Duration::ZERO) {
                                    Err(drive::Error::Shutdown) => break,
                                    result => result?,
                                }
                                if prior == SATURATED_DATAGRAMS
                                    && let Some(next) = app.inspect().close_at(start.moment_at(at.into_raw()))
                                    && next > at
                                {
                                    at = next;
                                } else {
                                    at = at.try_add(ACK_TICK).expect("turn clock");
                                }
                            }
                            Ok(app.inspect().gso_active == Some(true))
                        },
                    )
                    .expect("session completion")
                    .expect("application completion");

                    let srv_done = srv_net
                        .finish()
                        .expect("every server output owner must be settled");
                    let cli_done = cli_net
                        .finish()
                        .expect("every client output owner must be settled");
                    let srv_up = srv_log.established.take();
                    let cli_up = cli_log.established.take();
                    assert!(
                        !elapsed.get(),
                        "loopback deadline elapsed after {} handshakes, {} admissions, {} deliveries; \
                             server sent {}/{}/{} operations/datagrams/bytes \
                             and client sent {}/{}/{}",
                        srv_up.len() + cli_up.len(),
                        fair.admitted.get(),
                        fair.received.get(),
                        srv_done.operations(),
                        srv_done.datagrams(),
                        srv_done.bytes(),
                        cli_done.operations(),
                        cli_done.datagrams(),
                        cli_done.bytes(),
                    );
                    assert_eq!(srv_up.len() + cli_up.len(), 2);
                    assert_eq!(srv_up.len(), 1);
                    assert_eq!(cli_up.len(), 1);
                    assert!(!srv_log.certificates.get());
                    assert!(!cli_log.certificates.get());
                    assert!(srv_log.packet.take().is_none());
                    assert!(cli_log.packet.take().is_none());
                    assert_eq!(fair.admitted.get(), SATURATED_DATAGRAMS);
                    assert_eq!(fair.received.get(), SATURATED_DATAGRAMS);
                    assert!(
                        !fair.stale.get(),
                        "stale handle must not select a connection"
                    );
                    let failures = fair.failures.take();
                    assert!(
                        failures.is_empty(),
                        "bounded saturated sends must not fail terminally: {failures:?}",
                    );
                    let first = fair
                        .first_received_at
                        .get()
                        .expect("client must observe saturated endpoint output");
                    assert!(
                        first < SATURATED_DATAGRAMS,
                        "application drained before transport and output progressed"
                    );
                    let oracle = mem::replace(
                        &mut *fair.packets.oracle.borrow_mut(),
                        Oracle::new(Packets::scenario().expect("saturated scenario")),
                    );
                    assert!(oracle.is_complete(), "all saturated payloads must arrive");
                    let done = oracle
                        .finish()
                        .expect("every saturated payload must be delivered");
                    assert_eq!(done.delivered(), SATURATED_DATAGRAMS);
                    assert_eq!(done.bytes(), SATURATED_DATAGRAMS * APPLICATION_PAYLOAD);
                    (active, [srv_done, cli_done])
                })
                .expect("domain completion");
            teardown
                .verify()
                .expect("both endpoint receive operations must retire exactly once");
            output
        };
        if !lane.is_gso() {
            assert!(!active);
        }
        for net in [server, client] {
            assert_eq!(net.failed_ops(), 0);
            assert_eq!(net.shutdowns(), 0);
        }
        let saved = server.saved_ops();
        if active && bytes > 1200 {
            assert!(server.gso_ops() != 0);
            assert!(saved != 0);
            assert!(server.max_batch() > 1);
            assert!(server.operations() < server.datagrams());
        } else {
            assert_eq!(server.gso_ops(), 0);
            assert_eq!(saved, 0);
        }
    }
}
