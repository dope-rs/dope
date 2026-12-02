pub mod common;

use common::{
    recovery,
    suite::peers::{
        config::{FixedTime, Parameters as _},
        tls::{Authentication, Forged},
    },
};
use dope::{
    core::{
        control,
        driver::{life::domain, route::Id, schedule::clock},
        executor::session,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{
        self,
        life::{options::Options, tls::clients},
        wire::Handshake,
    },
    errors,
    proto::param,
    runtime::endpoint::{self, client, server},
};
use dope_test::harness::scenario::TIMEOUT;
use dope_tls::config::raw::Identity;
use rustls::{
    AlertDescription, CertificateError, Error, PeerIncompatible, Side, pki_types::ServerName,
};
use std::{
    net::{Ipv4Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

enum Datagrams {
    Request,
    Response,
    Returned,
}

#[pin_project::pin_project]
#[derive(dope::Application)]
#[dispatcher(driver = 'd)]
#[coordinate]
struct Mutual<'d> {
    #[pin]
    #[app(control)]
    server: endpoint::Endpoint<'d, 0, Authentication<'d, 0>>,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, Authentication<'d, 1>>,
    #[dispatcher(state)]
    connect: Option<(SocketAddr, clients::Authority, Options, Vec<u8>)>,
    #[dispatcher(state)]
    traffic: Option<Datagrams>,
    #[dispatcher(state)]
    stop: Option<shutdown::Trigger>,
    #[dispatcher(schedule)]
    timeout: clock::Deadline<'d>,
}

impl<'d> Mutual<'d> {
    fn coordinate(mut this: mutual_coord::Fields<'_, 'd>) -> control::Flow {
        if this.stop.is_none() {
            return control::Flow::Idle;
        }
        let now = this.step.now();
        assert!(!this.timeout.is_due(now), "mutual-auth handshake deadline");
        if let Some((peer, authority, options, dcid)) = this.connect.take() {
            this.client
                .connect_with(now, peer, &authority, options, dcid)
                .expect("original mutual-auth connection");
        }
        if !this.server.handler().errors.is_empty() || !this.client.handler().errors.is_empty() {
            this.stop
                .take()
                .expect("one shutdown")
                .fire()
                .expect("shutdown");
            return control::Flow::Idle;
        }
        let (Some(server), Some(client)) =
            (this.server.handler().ready, this.client.handler().ready)
        else {
            return control::Flow::More;
        };
        if let Some(traffic) = this.traffic.take() {
            *this.traffic = match traffic {
                Datagrams::Request => {
                    this.client.with_conn(now, client, |connection| {
                        let mut conn = connection.expect("ready client");
                        assert!(conn.view().peer_certificates().is_some());
                        let view = conn.view();
                        let params = view.params().expect("negotiated server parameters");
                        assert_eq!(params.timing().idle_ms(), 30_000);
                        assert_eq!(params.flow().datagram(), Some(65_535));
                        conn.try_datagram(b"hello server".to_vec())
                            .expect("client datagram");
                    });
                    this.server.with_conn(now, server, |connection| {
                        let conn = connection.expect("ready server");
                        assert!(conn.view().peer_certificates().is_none());
                        assert_eq!(
                            conn.view()
                                .params()
                                .expect("negotiated client parameters")
                                .flow()
                                .datagram(),
                            Some(65_535),
                        );
                    });
                    Some(Datagrams::Response)
                }
                Datagrams::Response => this.server.with_conn(now, server, |connection| {
                    let mut conn = connection.expect("server datagram receiver");
                    let Some(bytes) = conn.recv_datagram() else {
                        return Some(Datagrams::Response);
                    };
                    assert_eq!(bytes.as_slice(), b"hello server");
                    assert!(conn.recv_datagram().is_none());
                    conn.try_datagram(b"hello client".to_vec())
                        .expect("server datagram");
                    Some(Datagrams::Returned)
                }),
                Datagrams::Returned => this.client.with_conn(now, client, |connection| {
                    let mut conn = connection.expect("client datagram receiver");
                    let Some(bytes) = conn.recv_datagram() else {
                        return Some(Datagrams::Returned);
                    };
                    assert_eq!(bytes.as_slice(), b"hello client");
                    assert!(conn.recv_datagram().is_none());
                    None
                }),
            };
            if this.traffic.is_some() {
                return control::Flow::More;
            }
        }
        this.stop
            .take()
            .expect("one shutdown")
            .fire()
            .expect("shutdown");
        control::Flow::Idle
    }
}

#[test]
fn authenticates_peer_keys() {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .try_build()
        .expect("original mutual-auth parameters");
    let expected = [
        None,
        Some((
            Side::Server,
            Error::InvalidCertificate(CertificateError::ApplicationVerificationFailure),
            Some(AlertDescription::AccessDenied),
        )),
        Some((
            Side::Server,
            Error::PeerIncompatible(PeerIncompatible::IncorrectCertificateTypeExtension),
            Some(AlertDescription::HandshakeFailure),
        )),
        None,
        Some((
            Side::Client,
            Error::InvalidCertificate(CertificateError::BadSignature),
            Some(AlertDescription::DecryptError),
        )),
        Some((Side::Server, Error::NoApplicationProtocol, None)),
        Some((Side::Client, Error::FailedToGetCurrentTime, None)),
        None,
    ];
    for (index, expected) in expected.into_iter().enumerate() {
        let signing = Identity::from_seed(&[if index < 3 { 0x51 } else { 0x39 }; 32])
            .expect("original server identity");
        let pin = signing.public_key();
        let (server_tls, client_tls, server_options, client_options, dcid) = if index < 3 {
            let identity = (index != 2)
                .then(|| Identity::from_seed(&[0x52; 32]).expect("original client identity"));
            let authorized = Identity::from_seed(&[if index == 1 { 0x53 } else { 0x52 }; 32])
                .expect("original authorized client key")
                .public_key();
            let client = match identity {
                Some(identity) => identity.mutual(pin),
                None => Identity::client(pin),
            }
            .expect("original client TLS configuration");
            (
                signing
                    .server_auth(authorized)
                    .expect("required client authentication"),
                client,
                Options::try_from(params.clone()).expect("server options"),
                Options::try_from(params.clone()).expect("client options"),
                vec![0x42; 8],
            )
        } else {
            let mut server = signing.server().expect("original pinned server");
            let mut client = Identity::client(pin).expect("original pinned client");
            match index {
                4 => Forged::install(&mut server),
                5 => {
                    server.alpn_protocols = vec![b"h3".to_vec()];
                    client.alpn_protocols = vec![b"wrong".to_vec()];
                }
                6 => client.time_provider = Arc::new(FixedTime(None)),
                _ => {}
            }
            let (server_options, client_options, dcid) = if index >= 5 {
                (
                    Options::try_pto().expect("original server bounds"),
                    Options::try_pto().expect("original client bounds"),
                    vec![if index == 6 { 0x72 } else { 0x71 }; 8],
                )
            } else {
                (Options::default(), Options::default(), vec![0x73; 8])
            };
            (server, client, server_options, client_options, dcid)
        };
        let server = server::Plan::<0>::new(
            common::retry::BIND,
            server_tls,
            server_options,
            common::retry::ENDPOINT,
        )
        .expect("native authentication server");
        let client = client::Plan::<1>::new(common::retry::BIND, common::retry::ENDPOINT)
            .expect("native authentication client");
        let authority = clients::Authority::try_new(
            client_tls,
            ServerName::IpAddress(Ipv4Addr::LOCALHOST.into()),
        )
        .expect("client authority");
        let settings = common::retry::Events::settings(64, (server.as_ref(), client.as_ref()))
            .expect("both endpoint claims");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        let mut native = domain::Teardown::default();
        generation.run(
            &mut native, (), (),
            |(), _, core| {
                let (server, client, timeout) = {
                    let driver = core.driver();
                    let timeout = driver.clock().now().try_add(Duration::from_secs(2))
                        .expect("authentication deadline");
                    let server = server.bind(Authentication::default(), driver)
                        .expect("installed server");
                    let client = client.bind(Authentication::default(), driver)
                        .expect("installed client");
                    (server, client, timeout)
                };
                let remote = server.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(
                    &mut completion,
                    Mutual {
                        server, client, timeout,
                        connect: Some((remote, authority, client_options, dcid)),
                        traffic: (index == 7).then_some(Datagrams::Request),
                        stop: Some(stop),
                    },
                    TIMEOUT,
                    |app| {
                        let result = app.run_for(TIMEOUT);
                        let app = app.inspect();
                        let app = app.get_ref();
                        assert!(app.stop.is_none(), "native authentication result");
                        let server = app.server.handler();
                        let client = app.client.handler();
                        match expected.as_ref() {
                            None => assert!(
                                server.ready.is_some() && client.ready.is_some()
                                    && server.errors.is_empty() && client.errors.is_empty(),
                                "authorized peers establish",
                            ),
                            Some((side, expected, alert)) => {
                                let (ready, errors, certificates, other_ready, other_errors) = match side {
                                    Side::Server => (
                                        server.ready.is_some(), &server.errors, &server.certificates,
                                        client.ready.is_some(), &client.errors,
                                    ),
                                    Side::Client => (
                                        client.ready.is_some(), &client.errors, &client.certificates,
                                        server.ready.is_some(), &server.errors,
                                    ),
                                };
                                assert!(!ready);
                                assert!(!errors.is_empty());
                                assert!(errors.iter().all(|error| matches!(
                                    error,
                                    errors::Receive::Packet(conn::Error::Handshake(Handshake {
                                        error, alert: actual,
                                    })) if error == expected && alert.is_none_or(|wanted| *actual == Some(wanted))
                                )));
                                match side {
                                    Side::Server => assert!(other_errors.iter().all(|error| matches!(
                                        error, errors::Receive::Packet(conn::Error::PeerClosed)
                                    ))),
                                    Side::Client => {
                                        assert!(!other_ready);
                                        assert_eq!(errors.len(), 1);
                                        if index == 4 {
                                            assert_eq!(
                                                certificates.as_slice(),
                                                [Error::InvalidCertificate(CertificateError::BadSignature)],
                                            );
                                        }
                                    }
                                }
                            }
                        }
                        result.map(|_| ())
                    },
                ).expect("native session retirement").expect("authentication application");
            },
            &mut teardown,
        ).as_ref().map_err(|error| error.cause()).expect("native driver retirement");
        teardown
            .verify()
            .expect("both endpoint receives retire once");
    }
}
