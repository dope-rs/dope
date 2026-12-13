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
    native::{self, Error},
    state::{certs::Kind, name},
    times::Clock,
};
use dope_tls::config::keys::Identity;
use rustls::{
    CertificateError, ClientConfig, ClientConnection, Connection, PeerIncompatible, RootCertStore,
    ServerConfig, ServerConnection, StreamOwned,
    crypto::aws_lc_rs,
    pki_types::{CertificateDer, ServerName},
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

type HalfClosed = (
    StreamOwned<ClientConnection, UnixStream>,
    StreamOwned<ServerConnection, UnixStream>,
);

fn try_half_closed() -> Result<HalfClosed, Error> {
    let (cert, key) = Kind::certificate([42; 32], "example.com").map_err(Error::Certificate)?;
    let mut roots = RootCertStore::empty();
    roots
        .add(CertificateDer::from_slice(cert.as_ref()))
        .map_err(Error::Tls)?;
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
        .with_single_cert(vec![cert], key)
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
    let (Connection::Client(client), Connection::Server(server)) = (client, server) else {
        unreachable!("roles");
    };
    let (left, right) = UnixStream::pair().map_err(Error::Io)?;
    for socket in [&left, &right] {
        let timeout = Some(Duration::from_secs(3));
        socket.set_read_timeout(timeout).map_err(Error::Io)?;
        socket.set_write_timeout(timeout).map_err(Error::Io)?;
    }
    Ok((
        StreamOwned::new(client, left),
        StreamOwned::new(server, right),
    ))
}

fn handshake(
    server: &Arc<ServerConfig>,
    config: ClientConfig,
    name: ServerName<'static>,
) -> Result<(), Error> {
    let mut client = Connection::Client(
        ClientConnection::new(Arc::new(config), name).expect("client opens before certificate use"),
    );
    let mut server = Connection::Server(ServerConnection::new(server.clone()).expect("server"));
    pump(&mut client, &mut server)?;
    assert!(!client.is_handshaking() && !server.is_handshaking());
    Ok(())
}

#[test]
fn required_auth() {
    let identity = Identity::from_seed(&[1; 32]).expect("server key");
    let required = Identity::from_seed(&[2; 32]).expect("required client key");
    let other = Identity::from_seed(&[3; 32]).expect("other client key");
    let pin = identity.public_key();
    let server = Arc::new(
        identity
            .server_auth(required.public_key())
            .expect("mutual server config"),
    );
    let host = Ipv4Addr::LOCALHOST.into();
    let client = required.mutual(pin).expect("mutual client config");
    handshake(&server, client, host).expect("mutual handshake");
    let anon = Identity::client(pin).expect("client config");
    assert!(matches!(
        handshake(&server, anon, Ipv4Addr::LOCALHOST.into()),
        Err(Error::Tls(rustls::Error::PeerIncompatible(
            PeerIncompatible::IncorrectCertificateTypeExtension
        )))
    ));
    let wrong = other.mutual(pin).expect("wrong client config");
    assert!(matches!(
        handshake(&server, wrong, Ipv4Addr::LOCALHOST.into()),
        Err(Error::Tls(rustls::Error::InvalidCertificate(
            CertificateError::ApplicationVerificationFailure
        )))
    ));
}

#[test]
fn supplied_time() {
    let (roots, server) = Kind::trusted().expect("server identity");
    let server = Arc::new(server);
    let name = ServerName::try_from("host.local").expect("name");
    let fixed = Arc::new(Clock::VALID)
        .client(roots.clone())
        .expect("fixed clock");
    handshake(&server, fixed, name.clone()).expect("supplied time admits certificate");
    let absent = Arc::new(Clock(None)).client(roots).expect("absent clock");
    assert!(matches!(
        handshake(&server, absent, name),
        Err(Error::Tls(rustls::Error::FailedToGetCurrentTime))
    ));
}

#[test]
fn close_keeps_reads() {
    let (mut client, mut server) = try_half_closed().expect("native half-close");
    server.write_all(b"after close").expect("peer response");
    server.flush().expect("response output");
    let mut response = [0; 11];
    client.read_exact(&mut response).expect("response input");
    assert_eq!(&response, b"after close");
    assert!(client.conn.wants_read());
}

#[test]
#[ignore = "Rustls 0.23.48 asserts !sent_fatal_alert after local close_notify; run with --release --include-ignored"]
fn malformed_after_close() {
    let (mut client, mut server) = try_half_closed().expect("native half-close");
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
