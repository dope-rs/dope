fn pinned(server: rustls::ServerConfig, client: rustls::ClientConfig) -> Result<(), rustls::Error> {
    use dope_tls::Door;
    use rustls::CipherSuite;
    let door = Door::from(server);
    let server = door.as_ref().clone();
    assert_eq!(server.send_tls13_tickets, 0);
    assert!(!server.session_storage.can_cache());
    assert!(!server.ticketer.enabled());
    let (host, _) = crate::shake(server, client.into(), "localhost")?;
    let suite = host.negotiated_cipher_suite().map(|suite| suite.suite());
    assert_eq!(suite, Some(CipherSuite::TLS13_AES_128_GCM_SHA256));
    Ok(())
}

#[test]
fn mutual() {
    use rustls::PeerIncompatible;
    let (host, public) = dope_tls::Pin::new(&[1; 32]).expect("server");
    let (peer, key) = dope_tls::Pin::new(&[2; 32]).expect("client");
    let server = host.server(Some(key)).expect("require");
    let client = dope_tls::Pin::client(Some(peer), public).expect("mutual");
    pinned(server.clone(), client.clone()).expect("mutual");
    let (wrong, other) = dope_tls::Pin::new(&[3; 32]).expect("wrong");
    for (host, peer) in [
        (
            server.clone(),
            dope_tls::Pin::client(Some(wrong), public).expect("wrong client"),
        ),
        (
            dope_tls::Pin::new(&[3; 32])
                .expect("wrong")
                .0
                .server(Some(key))
                .expect("wrong server"),
            client,
        ),
    ] {
        use rustls::CertificateError;
        assert!(matches!(
            pinned(host, peer),
            Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure
            ))
        ));
    }
    let anon = dope_tls::Pin::client(None, other).expect("anonymous");
    assert!(matches!(
        pinned(server, anon.clone()),
        Err(rustls::Error::PeerIncompatible(
            PeerIncompatible::IncorrectCertificateTypeExtension
        ))
    ));
    let server = dope_tls::Pin::new(&[3; 32])
        .expect("key")
        .0
        .server(None)
        .expect("optional");
    pinned(server, anon).expect("server only");
}

#[test]
fn chain() {
    use dope_test::Cert;
    use dope_tls::Server;
    use rustls::{
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        version::TLS13,
    };
    let leaf = CertificateDer::from_pem_slice(Cert::TEXT.as_bytes()).expect("cert");
    let key = PrivateKeyDer::from_pem_slice(Cert::KEY.as_bytes()).expect("key");
    let server = rustls::ServerConfig::builder_with_provider(Server::provider().into())
        .with_protocol_versions(&[&TLS13])
        .expect("version")
        .with_no_client_auth()
        .with_single_cert(vec![leaf], key)
        .expect("chain");
    let client = dope_tls::Pin::client(None, [1; 32]).expect("client");
    assert!(matches!(
        crate::shake(server.into(), client.into(), "localhost"),
        Err(rustls::Error::PeerIncompatible(_))
    ));
}

#[test]
fn rfc8032() {
    let seed = b"\x9d\x61\xb1\x9d\xef\xfd\x5a\x60\xba\x84\x4a\xf4\x92\xec\x2c\xc4\
        \x44\x49\xc5\x69\x7b\x32\x69\x19\x70\x3b\xac\x03\x1c\xae\x7f\x60";
    let (_, public) = dope_tls::Pin::new(seed).expect("pin");
    assert_eq!(
        public,
        *b"\xd7\x5a\x98\x01\x82\xb1\x0a\xb7\xd5\x4b\xfe\xd3\xc9\x64\x07\x3a\
           \x0e\xe1\x72\xf3\xda\xa6\x23\x25\xaf\x02\x1a\x68\xf7\x07\x51\x1a"
    );
}
