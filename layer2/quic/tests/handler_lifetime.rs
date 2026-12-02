pub mod common;

use common::{
    peer, recovery,
    suite::{
        mux::pinned::{Capture, Counts},
        peers::tls,
    },
};
use dope::{
    core::{
        driver::{
            life::domain,
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::life::options::Options,
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{self, client, config::Config, server},
        receive,
    },
};
use dope_test::harness::{observe::VecCellExt as _, scenario::TIMEOUT};
use std::time::Duration;

const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 8,
    outgoing_bytes_capacity: 16 << 10,
    packet_buffer_slots: 8,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
struct Borrowed<'d, 'a> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<'d, 0, Capture<'a>>,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, Capture<'a>>,
}

#[test]
fn pin_keeps_address() {
    let local = Counts::default();
    let peer = Counts::default();
    let (signing, key) = peer::raw(0x51).expect("fixture server identity");
    let auth = tls::client(key).expect("fixture client authority");
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .try_build()
        .expect("fixture transport parameters");
    let server = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        signing.server().expect("fixture server TLS configuration"),
        Options::try_from(params.clone()).expect("fixture connection options"),
        ENDPOINT,
    )
    .expect("server plan");
    let client = client::Plan::<1, receive::Copied>::new(common::retry::BIND, ENDPOINT)
        .expect("client plan");
    let settings = Needs::from_tree(&(server.as_ref(), client.as_ref()))
        .expect("two endpoint claims")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
    let mut native = domain::Teardown::default();
    generation
        .run(
            &mut native,
            (),
            (),
            |(), _, core| {
                let (server, client) = {
                    let driver = core.driver();
                    (
                        server
                            .bind(Capture::new(&peer), driver)
                            .expect("borrowed server handler"),
                        client
                            .bind(Capture::new(&local), driver)
                            .expect("borrowed client handler"),
                    )
                };
                let remote = server.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(
                    &mut completion,
                    Borrowed { server, client },
                    TIMEOUT,
                    |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let handle = loop {
                            let mut turn = app.turn(bound).expect("connection turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                let handle = endpoints
                                    .client
                                    .connect(
                                        step.now(),
                                        remote,
                                        &auth,
                                        params.clone(),
                                        vec![0x42; 8],
                                    )
                                    .expect("borrowed handler connection");
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("connection progress");
                                break handle;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connection admission");
                        };
                        loop {
                            let turn = app.turn(bound).expect("handshake turn");
                            if local.ready.len() == 1 && peer.ready.len() == 1 {
                                let _ = turn.finish().expect("handshake settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("handshake wait");
                        }
                        assert_eq!(local.created.get(), 1);
                        assert_eq!(peer.created.get(), 1);
                        for counts in [&local, &peer] {
                            let ready = counts.ready.take();
                            assert_eq!(ready, [0]);
                            counts.ready.set(ready);
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("datagram admission turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                endpoints
                                    .client
                                    .try_datagram(step.now(), handle, b"pinned e2e".to_vec())
                                    .expect("retained connection datagram");
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("datagram progress");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("datagram admission");
                        }
                        loop {
                            let turn = app.turn(bound).expect("datagram receive turn");
                            if peer.bytes.len() == 1 {
                                let _ = turn.finish().expect("datagram settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("datagram wait");
                        }
                        loop {
                            let mut turn = app.turn(bound).expect("close turn");
                            if let Some((mut endpoints, step)) = turn.step() {
                                assert_eq!(endpoints.client.try_close(step.now(), handle), Ok(()));
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("close progress");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("close admission");
                        }
                        loop {
                            let turn = app.turn(bound).expect("local terminal turn");
                            if local.retired.len() == 1 {
                                let _ = turn.finish().expect("local terminal settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("local terminal wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    },
                )
                .expect("native retirement")
                .expect("application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("driver retirement");
    teardown.verify().expect("both native receives retire once");
    assert_eq!(local.shutting.take(), [(1, 0)]);
    assert_eq!(local.retired.take(), [(2, 1)]);
    assert_eq!(peer.shutting.take(), [(1, 0)]);
    assert_eq!(peer.retired.take(), [(2, 1)]);
    assert_eq!(local.causes.get(), 1);
    assert_eq!(local.certificates.get(), 0);
    assert_eq!(peer.certificates.get(), 0);
    assert_eq!(peer.bytes.len(), 1);
    for counts in [&local, &peer] {
        let sites = counts.sites.take();
        let first = sites.first().expect("handler observed");
        assert!(sites.iter().all(|site| site == first));
        assert_eq!(counts.ready.take(), [0]);
        assert!(counts.bytes.take().iter().all(|data| data == b"pinned e2e"));
    }
}
