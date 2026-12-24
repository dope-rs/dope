use rustls::crypto;
use std::sync;

type Ends = (rustls::ServerConnection, rustls::ClientConnection);

fn setup(dir: &dope_test::Dir) -> (dope_test::Cert, sync::Arc<rustls::RootCertStore>) {
    use dope_tls::Trust;
    let pair = dope_test::Cert::new(dir).expect("pair");
    let trust = Trust::roots(Some(&pair.cert)).expect("trust");
    (pair, trust)
}

fn serve(
    pair: &dope_test::Cert,
    alpn: &[&[u8]],
    ca: Option<sync::Arc<rustls::RootCertStore>>,
) -> sync::Arc<rustls::ServerConfig> {
    use dope_tls::Certs;
    let certs = Certs::<()>::open([(pair.cert.clone(), pair.key.clone())]).expect("certs");
    let door = dope_tls::Server::config(certs, alpn, ca);
    door.expect("server").as_ref().clone()
}

/// a foreign server that resumes by ticket or session ID
fn other(seals: bool) -> sync::Arc<rustls::ServerConfig> {
    use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject as _};
    let cert = CertificateDer::from_pem_slice(dope_test::Cert::TEXT.as_bytes()).expect("cert");
    let key = PrivateKeyDer::from_pem_slice(dope_test::Cert::KEY.as_bytes()).expect("key");
    let builder = rustls::ServerConfig::builder_with_provider(dope_tls::Server::provider().into())
        .with_safe_default_protocol_versions()
        .expect("versions");
    let builder = builder.with_no_client_auth();
    let mut config = builder.with_single_cert(vec![cert], key).expect("pair");
    if seals {
        use rustls::crypto::aws_lc_rs::Ticketer;
        config.ticketer = Ticketer::new().expect("ticketer");
    }
    config.into()
}

pub(crate) fn dial(
    trust: sync::Arc<rustls::RootCertStore>,
    provider: crypto::CryptoProvider,
    version: &'static rustls::SupportedProtocolVersion,
) -> sync::Arc<rustls::ClientConfig> {
    rustls::ClientConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[version])
        .expect("version")
        .with_root_certificates(trust)
        .with_no_client_auth()
        .into()
}

fn talk((host, peer): &mut Ends) {
    use std::io::{Read as _, Write as _};
    let mut wire = Vec::new();
    let mut text = [0; 3];
    peer.writer().write_all(b"ask").expect("ask");
    peer.write_tls(&mut wire).expect("ask");
    host.read_tls(&mut &wire[..]).expect("ask");
    host.process_new_packets().expect("ask");
    host.reader().read_exact(&mut text).expect("ask");
    assert_eq!(&text, b"ask");
    wire.clear();
    host.writer().write_all(b"say").expect("answer");
    host.write_tls(&mut wire).expect("answer");
    peer.read_tls(&mut &wire[..]).expect("answer");
    peer.process_new_packets().expect("answer");
    peer.reader().read_exact(&mut text).expect("answer");
    assert_eq!(&text, b"say");
}

fn whole(host: &sync::Arc<rustls::ServerConfig>, client: &sync::Arc<rustls::ClientConfig>) {
    let mut ends = crate::shake(host.clone(), client.clone(), "localhost").expect("handshake");
    talk(&mut ends);
    let (host, peer) = ends;
    assert_eq!(host.handshake_kind(), Some(rustls::HandshakeKind::Full));
    assert_eq!(peer.handshake_kind(), Some(rustls::HandshakeKind::Full));
    assert_eq!(peer.tls13_tickets_received(), 0);
}

#[test]
fn again() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "again");
    let (pair, trust) = setup(&dir);
    let host = serve(&pair, &[], None);
    for version in [&rustls::version::TLS13, &rustls::version::TLS12] {
        let client = dial(trust.clone(), dope_tls::Client::provider(), version);
        for _ in 0..3 {
            whole(&host, &client);
        }
    }
}

#[test]
fn stale() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "stale");
    let (pair, trust) = setup(&dir);
    let host = serve(&pair, &[], None);
    for (version, seals) in [
        (&rustls::version::TLS13, true),
        (&rustls::version::TLS13, false),
        (&rustls::version::TLS12, true),
        (&rustls::version::TLS12, false),
    ] {
        let other = other(seals);
        let client = dial(trust.clone(), dope_tls::Client::provider(), version);
        for kind in [rustls::HandshakeKind::Full, rustls::HandshakeKind::Resumed] {
            let ends = crate::shake(other.clone(), client.clone(), "localhost");
            assert_eq!(ends.expect("other").1.handshake_kind(), Some(kind));
        }
        for _ in 0..2 {
            whole(&host, &client);
        }
    }
}

#[test]
fn silent() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "silent");
    let (pair, trust) = setup(&dir);
    let client = dial(trust, dope_tls::Client::provider(), &rustls::version::TLS12);
    let mut peer =
        rustls::ClientConnection::new(client, "localhost".try_into().expect("name")).expect("peer");
    let mut host = rustls::ServerConnection::new(serve(&pair, &[], None)).expect("host");
    let mut flight = |peer: &mut rustls::ClientConnection| {
        let mut wire = Vec::new();
        peer.write_tls(&mut wire).expect("offer");
        host.read_tls(&mut &wire[..]).expect("input");
        host.process_new_packets().expect("offer");
        wire.clear();
        while host.wants_write() {
            host.write_tls(&mut wire).expect("answer");
        }
        peer.read_tls(&mut &wire[..]).expect("input");
        peer.process_new_packets().expect("answer");
        wire
    };
    let hello = flight(&mut peer);
    assert_eq!((hello[0], hello[5]), (22, 2), "a ServerHello");
    let rest = &hello[5 + 4 + 2 + 32..];
    assert_eq!(rest[0], 0, "an id by which to resume");
    let (size, mut rest) = rest[4..].split_first_chunk().expect("extensions");
    let mut left = usize::from(u16::from_be_bytes(*size));
    while left != 0 {
        let ([a, b, c, d], next) = rest.split_first_chunk().expect("extension");
        assert_ne!(u16::from_be_bytes([*a, *b]), 35, "session_ticket");
        let size = usize::from(u16::from_be_bytes([*c, *d]));
        rest = &next[size..];
        left -= 4 + size;
    }
    let last = flight(&mut peer);
    assert_eq!(
        last[0], 20,
        "ChangeCipherSpec comes first, no NewSessionTicket"
    );
    assert!(!peer.is_handshaking());
}

#[test]
fn shut() {
    use std::fs::write;
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "shut");
    let (pair, trust) = setup(&dir);
    let shut = serve(&pair, &[], Some(trust.clone()));
    for version in [&rustls::version::TLS13, &rustls::version::TLS12] {
        let client = dial(trust.clone(), dope_tls::Client::provider(), version);
        let other = other(true);
        crate::shake(other, client.clone(), "localhost").expect("the open door");
        assert!(matches!(
            crate::shake(shut.clone(), client, "localhost"),
            Err(rustls::Error::NoCertificatesPresented)
        ));
    }
    let files = dir.join("identity");
    let both = [dope_test::Cert::TEXT, dope_test::Cert::KEY].concat();
    write(&files, both).expect("PEM");
    let known = dope_tls::Client::config(trust, &[], Some((&files, &files))).expect("client");
    let known = sync::Arc::new(known);
    for _ in 0..2 {
        whole(&shut, &known);
    }
}

#[test]
fn suites() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
        TLS13_AES_128_GCM_SHA256, TLS13_CHACHA20_POLY1305_SHA256,
    };
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "suites");
    let (pair, trust) = setup(&dir);
    let host = serve(&pair, &[b"h2"], None);
    for (version, suite, first) in [
        (
            &rustls::version::TLS13,
            TLS13_AES_128_GCM_SHA256,
            TLS13_CHACHA20_POLY1305_SHA256,
        ),
        (
            &rustls::version::TLS12,
            TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
            TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256,
        ),
    ] {
        let mut provider = dope_tls::Client::provider();
        provider.cipher_suites = vec![first, suite];
        let client = dial(trust.clone(), provider, version);
        let (_, peer) = crate::shake(host.clone(), client, "localhost").expect("handshake");
        assert_eq!(peer.negotiated_cipher_suite(), Some(suite));
        assert_eq!(peer.alpn_protocol(), None);
    }
}

#[test]
fn alpn() {
    let dir = dope_test::Dir::new(env!("CARGO_TARGET_TMPDIR"), "alpn");
    let (pair, trust) = setup(&dir);
    let host = serve(&pair, &[b"h2"], None);
    let offer = |protocol: &[u8]| {
        let client = dope_tls::Client::config(trust.clone(), &[protocol], None).expect("client");
        crate::shake(host.clone(), client.into(), "localhost")
    };
    assert_eq!(
        offer(b"h2").expect("ALPN").1.alpn_protocol(),
        Some(b"h2".as_slice())
    );
    assert!(matches!(
        offer(b"h3"),
        Err(rustls::Error::NoApplicationProtocol)
    ));
}
