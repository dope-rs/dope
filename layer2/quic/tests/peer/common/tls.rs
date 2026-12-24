use dope_tls::rustls::{self, crypto, crypto::cipher, pki_types, quic, version};
use std::sync;

pub(crate) fn cert<'a>() -> pki_types::CertificateDer<'a> {
    use dope_tls::rustls::pki_types::pem::PemObject;
    pki_types::CertificateDer::from_pem_slice(dope_test::Cert::TEXT.as_bytes())
        .expect("certificate")
}

pub(crate) fn key<'a>() -> pki_types::PrivateKeyDer<'a> {
    use dope_tls::rustls::pki_types::pem::PemObject;
    pki_types::PrivateKeyDer::from_pem_slice(dope_test::Cert::KEY.as_bytes()).expect("private key")
}

pub(crate) const ALPN: &[u8] = b"test";

/// `keys`: packets one key may seal, and packets that may fail to open
fn provider(keys: Option<[u64; 2]>) -> sync::Arc<crypto::CryptoProvider> {
    let mut provider = dope_tls::Server::provider();
    if let Some(limit) = keys {
        let suites = &provider.cipher_suites;
        let suite = suites.iter().find_map(|suite| suite.tls13());
        let suite = suite.expect("suite");
        let algo = suite.quic.expect("quic");
        let suite = rustls::Tls13CipherSuite {
            common: crypto::CipherSuiteCommon { ..suite.common },
            hkdf_provider: suite.hkdf_provider,
            aead_alg: suite.aead_alg,
            quic: Some(Box::leak(Box::new(Few(algo, limit)))),
        };
        let suite = Box::leak(Box::new(suite));
        provider.cipher_suites.insert(0, (&*suite).into());
    }
    sync::Arc::new(provider)
}

struct Few<'a, A: ?Sized>(&'a A, [u64; 2]);

impl<A: quic::Algorithm + ?Sized> quic::Algorithm for Few<'_, A> {
    fn packet_key(&self, key: cipher::AeadKey, iv: cipher::Iv) -> Box<dyn quic::PacketKey> {
        let key = self.0.packet_key(key, iv);
        let [seals, opens] = self.1;
        Box::new(Limit { key, seals, opens })
    }

    fn header_protection_key(&self, key: cipher::AeadKey) -> Box<dyn quic::HeaderProtectionKey> {
        self.0.header_protection_key(key)
    }

    fn aead_key_len(&self) -> usize {
        self.0.aead_key_len()
    }
}

struct Limit<K: ?Sized> {
    key: Box<K>,
    seals: u64,
    opens: u64,
}

impl<K: quic::PacketKey + ?Sized> quic::PacketKey for Limit<K> {
    fn encrypt_in_place(
        &self,
        number: u64,
        head: &[u8],
        bytes: &mut [u8],
    ) -> Result<quic::Tag, rustls::Error> {
        self.key.encrypt_in_place(number, head, bytes)
    }

    fn decrypt_in_place<'a>(
        &self,
        number: u64,
        head: &[u8],
        bytes: &'a mut [u8],
    ) -> Result<&'a [u8], rustls::Error> {
        self.key.decrypt_in_place(number, head, bytes)
    }

    fn tag_len(&self) -> usize {
        self.key.tag_len()
    }

    fn confidentiality_limit(&self) -> u64 {
        self.seals
    }

    fn integrity_limit(&self) -> u64 {
        self.opens
    }
}

pub(crate) fn host<'a>() -> pki_types::ServerName<'a> {
    use std::net::Ipv4Addr;
    Ipv4Addr::LOCALHOST.into()
}

pub(crate) fn server(keys: Option<[u64; 2]>) -> rustls::ServerConfig {
    chain(1, true, keys)
}

pub(crate) fn chain(count: usize, trust: bool, keys: Option<[u64; 2]>) -> rustls::ServerConfig {
    let mut leaf = cert();
    if !trust {
        let mut bytes = leaf.to_vec();
        *bytes.last_mut().expect("signature") ^= 1;
        leaf = bytes.into();
    }
    let mut config = rustls::ServerConfig::builder_with_provider(provider(keys))
        .with_protocol_versions(&[&version::TLS13])
        .expect("tls")
        .with_no_client_auth()
        .with_single_cert(vec![leaf; count], key())
        .expect("tls");
    config.send_tls13_tickets = 0;
    config.alpn_protocols = vec![ALPN.to_vec()];
    config
}

pub(crate) fn client(keys: Option<[u64; 2]>) -> rustls::ClientConfig {
    trusts(keys, true)
}

pub(crate) fn trusts(keys: Option<[u64; 2]>, trust: bool) -> rustls::ClientConfig {
    roots(provider(keys), trust)
}

/// X25519 alone keeps the ClientHello in one datagram
pub(crate) fn short(trust: bool) -> rustls::ClientConfig {
    use dope_tls::rustls::crypto::aws_lc_rs::{default_provider, kx_group::X25519};
    let mut provider = default_provider();
    provider.kx_groups = vec![X25519];
    roots(provider.into(), trust)
}

/// a door from `Server::config`
pub(crate) fn door() -> dope_tls::Door {
    use dope_test::Dir;
    use dope_tls::Certs;
    let dir = Dir::new(env!("CARGO_TARGET_TMPDIR"), "door");
    let dope_test::Cert { cert, key } = dope_test::Cert::new(&dir).expect("pair");
    let certs = Certs::<()>::open([(cert, key)]).expect("certs");
    dope_tls::Server::config(certs, &[ALPN], None).expect("door")
}

pub(crate) fn roots(
    provider: sync::Arc<crypto::CryptoProvider>,
    trust: bool,
) -> rustls::ClientConfig {
    use dope_tls::rustls::RootCertStore;
    let mut roots = RootCertStore::empty();
    if trust {
        roots.add(cert()).expect("root");
    }
    let mut config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&version::TLS13])
        .expect("tls")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.alpn_protocols = vec![ALPN.to_vec()];
    config
}
