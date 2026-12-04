use crate::common::retry;
use crate::common::{
    recovery,
    suite::peers::{
        config::{FixedTime, Parameters as _},
        tls::{Auth, Forged},
    },
};
use dope::core::executor::Build as _;
use dope::{
    core::{
        control,
        driver::{route::Id, schedule::clock},
        executor::session::Session,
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
    runtime::{
        endpoint::{self, client, server},
        receive,
    },
};
use dope_test::harness::scenario::TIMEOUT;
use dope_tls::config::keys::Identity;
use rustls::{
    AlertDescription, CertificateError, Error, PeerIncompatible, Side,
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
    server: endpoint::Endpoint<'d, 0, Auth<'d, 0>>,
    #[pin]
    #[app(control)]
    client: endpoint::Endpoint<'d, 1, Auth<'d, 1>>,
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
        if let Some((peer, auth, options, dcid)) = this.connect.take() {
            this.client
                .connect(now, peer, &auth, options, dcid)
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
                    this.client.connections(now).run(client, |conn| {
                        let (_, mut conn) = conn.expect("ready client");
                        assert!(conn.view().tls().certs().is_some());
                        let view = conn.view();
                        let params = view
                            .peer()
                            .transport_params
                            .as_ref()
                            .expect("negotiated server parameters");
                        assert_eq!(params.timing().idle_ms(), 30_000);
                        assert_eq!(params.flow().datagram(), Some(65_535));
                        conn.packets().try_datagram(b"hello server".to_vec())
                            .expect("client datagram");
                    });
                    this.server.connections(now).run(server, |conn| {
                        let (_, conn) = conn.expect("ready server");
                        assert!(conn.view().tls().certs().is_none());
                        assert_eq!(
                            conn.view()
                                .peer()
                                .transport_params
                                .as_ref()
                                .expect("negotiated client parameters")
                                .flow()
                                .datagram(),
                            Some(65_535),
                        );
                    });
                    Some(Datagrams::Response)
                }
                Datagrams::Response => this.server.connections(now).run(server, |conn| {
                    let (_, mut conn) = conn.expect("server datagram receiver");
                    let Some(bytes) = conn.packets().pop_datagram() else {
                        return Some(Datagrams::Response);
                    };
                    assert_eq!(bytes.as_slice(), b"hello server");
                    assert!(conn.packets().pop_datagram().is_none());
                    conn.packets().try_datagram(b"hello client".to_vec())
                        .expect("server datagram");
                    Some(Datagrams::Returned)
                }),
                Datagrams::Returned => this.client.connections(now).run(client, |conn| {
                    let (_, mut conn) = conn.expect("client datagram receiver");
                    let Some(bytes) = conn.packets().pop_datagram() else {
                        return Some(Datagrams::Returned);
                    };
                    assert_eq!(bytes.as_slice(), b"hello client");
                    assert!(conn.packets().pop_datagram().is_none());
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
        let (srv_tls, cli_tls, srv_opts, cli_opts, dcid) = if index < 3 {
            let identity = (index != 2)
                .then(|| Identity::from_seed(&[0x52; 32]).expect("original client identity"));
            let allowed = Identity::from_seed(&[if index == 1 { 0x53 } else { 0x52 }; 32])
                .expect("original authorized client key")
                .public_key();
            let client = match identity {
                Some(identity) => identity.mutual(pin),
                None => Identity::client(pin),
            }
            .expect("original client TLS configuration");
            (
                signing
                    .server_auth(allowed)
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
            let (srv_opts, cli_opts, dcid) = if index >= 5 {
                (
                    Options::try_datagram::<1500>().expect("original server bounds"),
                    Options::try_datagram::<1500>().expect("original client bounds"),
                    vec![if index == 6 { 0x72 } else { 0x71 }; 8],
                )
            } else {
                (Options::default(), Options::default(), vec![0x73; 8])
            };
            (server, client, srv_opts, cli_opts, dcid)
        };
        let server = server::Plan::<0, receive::Copied>::new(
            retry::BIND,
            srv_tls,
            srv_opts,
            retry::ENDPOINT,
        )
        .expect("native authentication server");
        let client = client::Plan::<1>::new(retry::BIND, retry::ENDPOINT)
            .expect("native authentication client");
        let auth =
            clients::Authority::try_new((cli_tls, Ipv4Addr::LOCALHOST)).expect("client authority");
        let settings = retry::Events::settings(64, (server.as_ref(), client.as_ref()))
            .expect("both endpoint claims");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>(), Id::fixed::<1>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let (server, client, timeout) = {
                    let timeout = core
                        .driver_ref()
                        .clock()
                        .now()
                        .try_add(Duration::from_secs(2))
                        .expect("authentication deadline");
                    let driver = core.driver();
                    let server = server.bind(Auth::default(), driver)
                        .expect("installed server");
                    let client = client.bind(Auth::default(), driver)
                        .expect("installed client");
                    (server, client, timeout)
                };
                let remote = server.local_addr();
                Session::run_for(core,
                    Mutual {
                        server, client, timeout,
                        connect: Some((remote, auth, cli_opts, dcid)),
                        traffic: (index == 7).then_some(Datagrams::Request),
                        stop: Some(stop),
                    },
                    TIMEOUT,
                    |app| {
                        let result = app.run(TIMEOUT);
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
                                let (ready, errors, certs, peer_up, peer_err) = match side {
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
                                    Side::Server => assert!(peer_err.iter().all(|error| matches!(
                                        error, errors::Receive::Packet(conn::Error::PeerClosed)
                                    ))),
                                    Side::Client => {
                                        assert!(!peer_up);
                                        assert_eq!(errors.len(), 1);
                                        if index == 4 {
                                            assert_eq!(
                                                certs.as_slice(),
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
            |native| native.expect("native driver retirement"),
        );
        teardown
            .verify()
            .expect("both endpoint receives retire once");
    }
}
