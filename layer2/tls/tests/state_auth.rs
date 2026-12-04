pub mod common;

use std::{
    io::{self, Read as _, Write as _},
    net::Ipv4Addr,
    num::NonZero,
    os::unix::net::UnixStream,
    sync::Arc,
    time::Duration,
};

use common::{
    Signer,
    native::{self, Error},
    state::name,
    times::{Absent, Fixed},
};
use dope_tls::config::{Ext as _, keys::Identity};
use rustls::{
    CertificateError, ClientConfig, ClientConnection, Connection, PeerIncompatible, RootCertStore,
    ServerConfig, ServerConnection, StreamOwned,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, UnixTime},
    time_provider::TimeProvider,
    version,
};

fn transfer(from: &mut Connection, to: &mut Connection) -> Result<(), Error> {
    native::input(to, &native::output(from)?)
}

fn pump(client: &mut Connection, server: &mut Connection) -> Result<(), Error> {
    for _ in 0..32 {
        if !client.wants_write() && !server.wants_write() {
            return Ok(());
        }
        transfer(client, server)?;
        transfer(server, client)?;
    }
    Err(Error::FlightLimit)
}

fn try_half_closed() -> Result<(ClientConnection, ServerConnection), Error> {
    let signer = Signer::new([42; 32]);
    let cert = CertificateDer::from(
        signer
            .certificate("example.com", rcgen::CertificateParams::default())
            .map_err(Error::Certificate)?,
    );
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).map_err(Error::Tls)?;
    let provider = Arc::new(aws_lc_rs::default_provider());
    let client = ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&version::TLS13])
        .map_err(Error::Tls)?
        .with_root_certificates(roots)
        .with_no_client_auth();
    let mut server = ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&version::TLS13])
        .map_err(Error::Tls)?
        .with_no_client_auth()
        .with_single_cert(vec![cert], signer.key())
        .map_err(Error::Tls)?;
    server.send_tls13_tickets = 0;
    let mut client =
        Connection::Client(ClientConnection::new(Arc::new(client), name()).map_err(Error::Tls)?);
    let mut server =
        Connection::Server(ServerConnection::new(Arc::new(server)).map_err(Error::Tls)?);
    pump(&mut client, &mut server)?;
    if client.is_handshaking() || server.is_handshaking() {
        return Err(Error::Handshake);
    }
    client.send_close_notify();
    transfer(&mut client, &mut server)?;
    if let Some(count) = NonZero::new(server.reader().read(&mut [0; 1]).map_err(Error::Io)?) {
        return Err(Error::Close(count));
    }
    match (client, server) {
        (Connection::Client(client), Connection::Server(server)) => Ok((client, server)),
        _ => unreachable!("roles"),
    }
}

#[test]
fn required_auth_completes() {
    let server = Identity::from_seed(&[1; 32]).expect("server key");
    let client = Identity::from_seed(&[2; 32]).expect("client key");
    let pin = server.public_key();
    let server = Arc::new(
        server
            .server_auth(client.public_key())
            .expect("mutual server config"),
    );
    let client = Arc::new(client.mutual(pin).expect("mutual client config"));
    let mut client = Connection::Client(
        ClientConnection::new(client, Ipv4Addr::LOCALHOST.into()).expect("client"),
    );
    let mut server = Connection::Server(ServerConnection::new(server).expect("server"));

    pump(&mut client, &mut server).expect("mutual handshake");
    assert!(!client.is_handshaking() && !server.is_handshaking());
}

#[test]
fn anonymous_is_rejected() {
    let identity = Identity::from_seed(&[1; 32]).expect("server key");
    let required = Identity::from_seed(&[2; 32]).expect("required client key");
    let client = Arc::new(Identity::client(identity.public_key()).expect("client config"));
    let server = Arc::new(
        identity
            .server_auth(required.public_key())
            .expect("mutual server config"),
    );
    let mut client = Connection::Client(
        ClientConnection::new(client, Ipv4Addr::LOCALHOST.into()).expect("client"),
    );
    let mut server = Connection::Server(ServerConnection::new(server).expect("server"));

    assert!(matches!(
        pump(&mut client, &mut server),
        Err(native::Error::Tls(rustls::Error::PeerIncompatible(
            PeerIncompatible::IncorrectCertificateTypeExtension
        )))
    ));
}

#[test]
fn client_pin_is_rejected() {
    let identity = Identity::from_seed(&[1; 32]).expect("server key");
    let required = Identity::from_seed(&[2; 32]).expect("required client key");
    let other = Identity::from_seed(&[3; 32]).expect("other client key");
    let client = Arc::new(
        other
            .mutual(identity.public_key())
            .expect("mutual client config"),
    );
    let server = Arc::new(
        identity
            .server_auth(required.public_key())
            .expect("mutual server config"),
    );
    let mut client = Connection::Client(
        ClientConnection::new(client, Ipv4Addr::LOCALHOST.into()).expect("client"),
    );
    let mut server = Connection::Server(ServerConnection::new(server).expect("server"));

    assert!(matches!(
        pump(&mut client, &mut server),
        Err(native::Error::Tls(rustls::Error::InvalidCertificate(
            CertificateError::ApplicationVerificationFailure
        )))
    ));
}

#[test]
fn server_pin_is_rejected() {
    let identity = Identity::from_seed(&[1; 32]).expect("server key");
    let required = Identity::from_seed(&[2; 32]).expect("required server key");
    let client = Arc::new(Identity::client(required.public_key()).expect("client config"));
    let server = Arc::new(identity.server().expect("server config"));
    let mut client = Connection::Client(
        ClientConnection::new(client, Ipv4Addr::LOCALHOST.into()).expect("client"),
    );
    let mut server = Connection::Server(ServerConnection::new(server).expect("server"));

    assert!(matches!(
        pump(&mut client, &mut server),
        Err(native::Error::Tls(rustls::Error::InvalidCertificate(
            CertificateError::ApplicationVerificationFailure
        )))
    ));
}

#[test]
fn supplied_time() {
    let signer = Signer::new([9; 32]);
    let cert = CertificateDer::from(
        signer
            .certificate("host.local", rcgen::CertificateParams::default())
            .expect("signed certificate"),
    );
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).expect("trust anchor");
    let roots = Arc::new(roots);
    let server = Arc::new(
        ServerConfig::try_tls13()
            .expect("server builder")
            .with_no_client_auth()
            .with_single_cert(vec![cert], signer.key())
            .expect("server identity"),
    );
    let fixed: Arc<dyn TimeProvider> = Arc::new(Fixed(UnixTime::since_unix_epoch(
        Duration::from_secs(1_735_689_600),
    )));
    for (provider, present) in [(fixed, true), (Arc::new(Absent), false)] {
        let mut config = ClientConfig::try_tls13()
            .expect("client builder")
            .with_root_certificates(Arc::clone(&roots))
            .with_no_client_auth();
        config.time_provider = provider;
        let mut client = Connection::Client(
            ClientConnection::new(Arc::new(config), "host.local".try_into().expect("name"))
                .expect("client opens before certificate use"),
        );
        let mut server =
            Connection::Server(ServerConnection::new(Arc::clone(&server)).expect("server"));

        let result = pump(&mut client, &mut server);
        if present {
            result.expect("supplied time admits certificate");
            assert!(!client.is_handshaking() && !server.is_handshaking());
        } else {
            assert!(matches!(
                result,
                Err(native::Error::Tls(rustls::Error::FailedToGetCurrentTime))
            ));
        }
    }
}

#[test]
fn close_keeps_reads() {
    let (client, server) = try_half_closed().expect("native half-close");
    let (left, right) = UnixStream::pair().expect("native socket pair");
    for socket in [&left, &right] {
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("read timeout");
        socket
            .set_write_timeout(Some(Duration::from_secs(3)))
            .expect("write timeout");
    }
    let mut client = StreamOwned::new(client, left);
    let mut server = StreamOwned::new(server, right);
    server.write_all(b"after close").expect("peer response");
    server.flush().expect("response output");
    let mut response = [0; 11];
    client.read_exact(&mut response).expect("response input");
    assert_eq!(&response, b"after close");
    assert!(client.conn.wants_read());
}

#[test]
#[ignore = "Rustls 0.23.46 asserts !sent_fatal_alert after local close_notify; run with --release --include-ignored"]
fn malformed_after_close() {
    let (client, server) = try_half_closed().expect("native half-close");
    let (left, right) = UnixStream::pair().expect("native socket pair");
    for socket in [&left, &right] {
        socket
            .set_read_timeout(Some(Duration::from_secs(3)))
            .expect("read timeout");
        socket
            .set_write_timeout(Some(Duration::from_secs(3)))
            .expect("write timeout");
    }
    let mut client = StreamOwned::new(client, left);
    let mut server = StreamOwned::new(server, right);
    server
        .sock
        .write_all(&[0xff, 3, 3, 0, 0])
        .expect("invalid peer record");
    assert!(matches!(client.read(&mut [0; 1]), Err(error)
        if error.kind() == io::ErrorKind::InvalidData
            && matches!(
                error.get_ref().and_then(|cause| cause.downcast_ref::<rustls::Error>()),
                Some(rustls::Error::InvalidMessage(rustls::InvalidMessage::InvalidContentType))
            )
    ));
}
