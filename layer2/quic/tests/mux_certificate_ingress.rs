pub mod common;

use common::{
    peer, recovery,
    suite::{
        openssl::{COMMANDS, Identity},
        peers::{
            packet::{Error as PeerError, Session},
            tls::{Authentication, Kind},
        },
    },
};
use dope::{
    core::{driver::route::Id, executor::session},
    runtime::shutdown,
};
use dope_quic::{
    conn::{self, life::options::Options, wire::Handshake},
    errors,
    proto::param,
    runtime::{endpoint::server, receive},
};
use dope_test::harness::{
    peer as native, peer::udp::Socket, scenario::TIMEOUT, support::file::Directory,
};
use dope_tls::config::{self, Ext as _, ProviderExt as _};
use rustls::{
    AlertDescription, ClientConfig, Error, ServerConfig,
    crypto::CryptoProvider,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    server::WebPkiClientVerifier,
};
use std::{env, fs, process::Command, sync::Arc, time::Duration};

fn authenticate(kind: Kind, corrupt: bool) {
    let (client, server) = match kind {
        Kind::Raw => {
            let (server, remote) = peer::raw(0x60).expect("server identity");
            let (client, local) = peer::raw(0x61).expect("client identity");
            (
                client.mutual(remote).expect("mutual client configuration"),
                server
                    .server_auth(local)
                    .expect("mutual server configuration"),
            )
        }
        Kind::X509 => {
            let mut cleanup = None;
            let base = env::temp_dir();
            let identity = {
                let root =
                    Directory::try_with(&base, "quic-certificate", |result| cleanup = Some(result))
                        .expect("certificate directory");
                for args in COMMANDS {
                    let output = Command::new("openssl")
                        .args(args)
                        .current_dir(root.path())
                        .output()
                        .expect("OpenSSL certificate command");
                    assert!(output.status.success(), "{args:?}: {output:?}");
                }
                Identity {
                    key: fs::read(root.path().join("key.der")).expect("DER private key"),
                    chain: [fs::read(root.path().join("cert.der")).expect("DER certificate")],
                }
            };
            let chain: Vec<_> = identity
                .chain
                .into_iter()
                .map(CertificateDer::from)
                .collect();
            let key = PrivatePkcs8KeyDer::from(identity.key);
            let mut roots = rustls::RootCertStore::empty();
            for cert in &chain {
                roots.add(cert.clone()).expect("fixture root certificate");
            }
            let roots = Arc::new(roots);
            let client = ClientConfig::try_tls13()
                .expect("TLS13 client builder")
                .with_root_certificates(Arc::clone(&roots))
                .with_client_auth_cert(chain.clone(), key.clone_key().into())
                .expect("client certificate");
            let verifier =
                WebPkiClientVerifier::builder_with_provider(roots, CryptoProvider::tls13())
                    .build()
                    .expect("client certificate verifier");
            let mut server = ServerConfig::try_tls13()
                .expect("TLS13 server builder")
                .with_client_cert_verifier(verifier)
                .with_single_cert(chain, key.into())
                .expect("server certificate");
            server.send_tls13_tickets = 0;
            if let Some(cleanup) = cleanup {
                cleanup.expect("fixture certificate cleanup");
            }
            (client, server)
        }
    };
    let params = param::Set::builder()
        .idle_ms(30_000)
        .try_build()
        .expect("original certificate parameters");
    let mut peer = Session::try_new(client, &params).expect("independent TLS client");
    let initial = peer.initial().expect("client Initial");
    let options = Options::try_from(params).expect("fixture options");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        server,
        options,
        common::retry::ENDPOINT,
    )
    .expect("native certificate server");
    let settings =
        common::retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("certificate peer socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    generation
        .run(
            (),
            (),
            |(), _, core| {
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("certificate deadline");
                    (
                        plan.bind(Authentication::default(), driver)
                            .expect("certificate endpoint"),
                        timeout,
                    )
                };
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                assert_eq!(
                    socket.send_to(&initial, remote).expect("Initial send"),
                    initial.len(),
                );
                let finish = loop {
                    let mut buffer = [0; 2048];
                    let finished = match socket.recv_from(&mut buffer) {
                        Err(native::Error::Syscall(error)) if error.is_block() => None,
                        result => {
                            let (len, from) = result.expect("native server handshake output");
                            assert_eq!(from, remote);
                            let _ = peer.receive(&mut buffer[..len], &socket, remote, None)
                                .expect("independent peer receives server flight");
                            match peer.finish(corrupt.then_some(kind.oid())) {
                                Err(PeerError::NotDone) => None,
                                result => Some(result.expect("client certificate flight")),
                            }
                        }
                    };
                    let mut turn = app.turn(()).expect("native handshake turn");
                    if let Some((endpoint, step)) = turn.step() {
                        assert!(!timeout.is_due(step.now()), "handshake deadline");
                        assert!(endpoint.handler().errors.is_empty());
                        assert!(endpoint.handler().certificates.is_empty());
                    }
                    if let Some(finish) = finished {
                        let _ = turn.finish().expect("finish handshake turn");
                        break finish;
                    }
                    turn.wait((), Duration::from_millis(10)).expect("native handshake wait");
                };
                assert_eq!(
                    socket.send_to(&finish, remote).expect("certificate flight send"),
                    finish.len(),
                );
                loop {
                    let mut turn = app.turn(()).expect("native authentication turn");
                    let observed = if let Some((endpoint, step)) = turn.step() {
                        assert!(!timeout.is_due(step.now()), "authentication deadline");
                        let auth = endpoint.handler();
                        if corrupt {
                            if auth.errors.is_empty() {
                                false
                            } else {
                                assert!(matches!(
                                    auth.errors.as_slice(),
                                    [errors::Receive::Packet(conn::Error::Handshake(Handshake {
                                        error: Error::InvalidCertificate(cause),
                                        alert,
                                    }))] if cause == &kind.error() && alert == &Some(kind.alert())
                                ));
                                assert_eq!(
                                    auth.certificates.as_slice(),
                                    &[Error::InvalidCertificate(kind.error())],
                                );
                                assert!(auth.ready.is_none());
                                true
                            }
                        } else {
                            assert!(auth.errors.is_empty());
                            assert!(auth.certificates.is_empty());
                            if let Some(handle) = auth.ready {
                                let (_, _, view) = endpoint.inspect(handle)
                                    .expect("authenticated connection");
                                assert!(view.is_ready());
                                true
                            } else {
                                false
                            }
                        }
                    } else {
                        false
                    };
                    if observed {
                        let _ = turn.finish().expect("finish authentication turn");
                        break;
                    }
                    turn.wait((), Duration::from_millis(10))
                        .expect("native authentication wait");
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("native certificate retirement")
            .expect("native certificate application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown
        .verify()
        .expect("certificate completion and cancellation");
}

#[test]
fn raw_certificate_rejected() {
    authenticate(Kind::Raw, true);
}

#[test]
fn x509_certificate_rejected() {
    authenticate(Kind::X509, true);
}

#[test]
fn x509_client_accepted() {
    authenticate(Kind::X509, false);
}

#[test]
fn schedules_initial_close() {
    let (signing, key) = peer::raw(0x60).expect("server identity");
    let mut server = signing.server().expect("server TLS configuration");
    server.alpn_protocols = vec![b"h3".to_vec()];
    let mut client = config::raw::Identity::client(key).expect("pinned server configuration");
    client.alpn_protocols = vec![b"wrong".to_vec()];
    let options = Options::default();
    let mut peer = Session::try_new(client, options.params()).expect("ALPN client");
    let initial = peer.initial().expect("ALPN Initial");
    let plan = server::Plan::<0, receive::Copied>::new(
        common::retry::BIND,
        server,
        options,
        common::retry::ENDPOINT,
    )
    .expect("native ALPN server");
    let settings =
        common::retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
    let socket = Socket::bind(common::retry::BIND).expect("ALPN peer socket");
    socket.nonblock(true);
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let generation = recovery::executor(source, settings);
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    generation
        .run(
            (),
            (),
            |(), _, core| {
                let (endpoint, timeout) = {
                    let driver = core.driver();
                    let timeout = driver
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("ALPN deadline");
                    (
                        plan.bind(Authentication::default(), driver)
                            .expect("ALPN endpoint"),
                        timeout,
                    )
                };
                let remote = endpoint.local_addr();
                session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("ALPN Initial send"),
                        initial.len(),
                    );
                    loop {
                        let mut buffer = [0; 2048];
                        let received = match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => None,
                            result => {
                                let (len, from) = result.expect("native Initial close output");
                                assert_eq!(from, remote);
                                assert_ne!(len, 0);
                                assert_eq!(buffer[0] & 0xf0, 0xc0, "Initial packet");
                                assert!(
                                    peer.receive(&mut buffer[..len], &socket, remote, None)
                                        .expect("authenticated Initial close")
                                        .is_none()
                                );
                                Some(len)
                            }
                        };
                        let mut turn = app.turn(()).expect("native ALPN turn");
                        if let Some((_endpoint, step)) = turn.step() {
                            assert!(!timeout.is_due(step.now()), "ALPN close deadline");
                        }
                        if received.is_some() {
                            let _ = turn.finish().expect("finish Initial close turn");
                            break;
                        }
                        turn.wait((), Duration::from_millis(10))
                            .expect("native ALPN wait");
                    }
                    let endpoint = app.inspect();
                    let auth = endpoint.get_ref().handler();
                    assert!(matches!(
                        auth.errors.as_slice(),
                        [errors::Receive::Packet(conn::Error::Handshake(Handshake {
                            error: Error::NoApplicationProtocol,
                            alert: Some(AlertDescription::NoApplicationProtocol),
                        }))]
                    ));
                    assert!(auth.certificates.is_empty());
                    assert!(auth.ready.is_none());
                    stop.fire().expect("shutdown");
                    app.run(TIMEOUT).map(|_| ())
                })
                .expect("native ALPN retirement")
                .expect("native ALPN application");
            },
            &mut teardown,
        )
        .as_ref()
        .map_err(|error| error.cause())
        .expect("native driver retirement");
    teardown.verify().expect("ALPN completion and cancellation");
}
