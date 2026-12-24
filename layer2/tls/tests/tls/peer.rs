use rustls::pki_types;

pub(super) struct Pair {
    pub(super) client: rustls::ClientConfig,
    pub(super) server: rustls::ServerConfig,
}

fn name() -> pki_types::ServerName<'static> {
    "localhost".try_into().expect("name")
}

impl Pair {
    pub(super) fn new(suite: rustls::SupportedCipherSuite, alpn: Option<&[u8]>) -> Self {
        use crate::{issue, names};
        use rustls::{
            RootCertStore, SignatureAlgorithm, crypto::aws_lc_rs::default_provider,
            pki_types::PrivatePkcs8KeyDer,
        };
        use std::sync::Arc;
        let alg = if suite.usable_for_signature_algorithm(SignatureAlgorithm::ECDSA) {
            use rcgen::PKCS_ECDSA_P256_SHA256;
            &PKCS_ECDSA_P256_SHA256
        } else {
            use rcgen::PKCS_RSA_SHA256;
            &PKCS_RSA_SHA256
        };
        let (cert, key) = issue(names(["localhost"]), alg);
        let mut roots = RootCertStore::empty();
        roots.add(cert.der().clone()).expect("root");
        let mut provider = default_provider();
        provider.cipher_suites = vec![suite];
        let provider = Arc::new(provider);
        let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[suite.version()])
            .expect("version")
            .with_root_certificates(roots)
            .with_no_client_auth();
        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[suite.version()])
            .expect("version")
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.into()],
                PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .expect("identity");
        client.enable_secret_extraction = true;
        server.enable_secret_extraction = true;
        if let Some(bytes) = alpn {
            client.alpn_protocols.push(bytes.to_vec());
            server.alpn_protocols.push(bytes.to_vec());
        }
        Self { client, server }
    }

    pub(super) fn aes() -> Self {
        use rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
        Self::new(TLS13_AES_128_GCM_SHA256, None)
    }

    pub(super) fn host<'d>(&self, line: Option<&'d dope_tls::Line<'d>>) -> crate::Host<'d> {
        use dope_tls::{Client, Server};
        crate::Host {
            client: Client::new(self.client.clone(), name()),
            server: line.map(|line| Server::new(self.server.clone(), line)),
            plain: false,
            ends: Vec::new(),
            broken: Vec::new(),
        }
    }

    pub(super) fn peer(&self, dial: bool) -> rustls::Connection {
        let mut conn = if dial {
            use rustls::ServerConnection;
            rustls::Connection::Server(
                ServerConnection::new(self.server.clone().into()).expect("server"),
            )
        } else {
            use rustls::ClientConnection;
            rustls::Connection::Client(
                ClientConnection::new(self.client.clone().into(), name()).expect("client"),
            )
        };
        conn.set_buffer_limit(None);
        conn
    }
}

pub(super) fn send(peer: &mut rustls::Connection) -> Vec<u8> {
    let mut bytes = Vec::new();
    while peer.wants_write() {
        assert!(peer.write_tls(&mut bytes).expect("send") > 0);
    }
    bytes
}

pub(super) fn read(peer: &mut rustls::Connection, mut bytes: &[u8]) -> Vec<u8> {
    use std::io::Read;
    let mut data = Vec::new();
    while !bytes.is_empty() {
        assert!(peer.read_tls(&mut bytes).expect("wire") > 0);
        let count = peer
            .process_new_packets()
            .expect("packets")
            .plaintext_bytes_to_read();
        let at = data.len();
        data.resize(at + count, 0);
        peer.reader().read_exact(&mut data[at..]).expect("read");
    }
    data
}

pub(super) fn sizes(mut bytes: &[u8]) -> Vec<usize> {
    let mut sizes = Vec::new();
    while !bytes.is_empty() {
        let n = u16::from_be_bytes([bytes[3], bytes[4]]) as usize;
        sizes.push(n);
        bytes = &bytes[n + 5..];
    }
    sizes
}
