use crate::common::{echo, rig, tls, wire};
use dope_quic::endpoint;
use dope_tls::{
    rustls,
    rustls::{crypto, version},
};
use std::sync::atomic;

const OLD: &str = "TLS 1.3 support is required for QUIC";
const BARE: &str = "TLS13_AES_128_GCM_SHA256 is required";

type Version = &'static rustls::SupportedProtocolVersion;

fn serves(provider: crypto::CryptoProvider, version: Version) -> rustls::ServerConfig {
    use crate::common::tls::{cert, key};
    let mut config = rustls::ServerConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[version])
        .expect("version")
        .with_no_client_auth()
        .with_single_cert(vec![cert()], key())
        .expect("certificate");
    config.alpn_protocols = vec![tls::ALPN.to_vec()];
    config
}

fn dials(provider: crypto::CryptoProvider, version: Version) -> rustls::ClientConfig {
    use dope_tls::rustls::RootCertStore;
    let mut config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_protocol_versions(&[version])
        .expect("version")
        .with_root_certificates(RootCertStore::empty())
        .with_no_client_auth();
    config.alpn_protocols = vec![tls::ALPN.to_vec()];
    config
}

fn own() -> crypto::CryptoProvider {
    use dope_tls::Client;
    Client::provider()
}

/// without the suite of the Initial packets
fn bare() -> crypto::CryptoProvider {
    use dope_tls::rustls::CipherSuite;
    let mut provider = own();
    let suites = &mut provider.cipher_suites;
    suites.retain(|suite| suite.suite() != CipherSuite::TLS13_AES_128_GCM_SHA256);
    provider
}

/// the error of an endpoint that does not start
fn refused(plan: endpoint::Plan<'_, echo::Place>) -> String {
    match endpoint::Endpoint::<'_, echo::Echo<false>, 16, 100>::new(plan) {
        Err(why @ endpoint::Start::Tls(_)) => why.to_string(),
        Err(why) => panic!("{why}"),
        Ok(_) => panic!("it starts"),
    }
}

#[test]
fn server() {
    for (config, words) in [
        (serves(own(), &version::TLS12), OLD),
        (serves(bare(), &version::TLS13), BARE),
    ] {
        let mut plan = rig::serve(endpoint::Worker::ONE, rig::Tls::NEW, None);
        plan.serve.as_mut().expect("a server").tls = config.into();
        let said = refused(plan);
        assert!(said.contains(words), "{said}");
    }
}

#[test]
fn client() {
    static NONE: Keys = Keys(atomic::AtomicU32::new(0));
    let mut dry = own();
    dry.kx_groups = vec![&NONE];
    for (config, words) in [
        (dials(own(), &version::TLS12), OLD),
        (dials(bare(), &version::TLS13), BARE),
        (dials(dry, &version::TLS13), "random"),
    ] {
        use crate::common::rig::{address, dial};
        let mut plan = dial(2, address(1), rig::Tls::NEW);
        plan.dial.as_mut().expect("a dialer").tls = config;
        let said = refused(plan);
        assert!(said.contains(words), "{said}");
    }
}

/// a key exchange group that fails after so many keys
#[derive(Debug)]
struct Keys(atomic::AtomicU32);

impl crypto::SupportedKxGroup for Keys {
    fn start(&self) -> Result<Box<dyn crypto::ActiveKeyExchange>, rustls::Error> {
        use dope_tls::rustls::crypto::aws_lc_rs::kx_group::X25519;
        use std::sync::atomic::Ordering;
        let count = self.0.load(Ordering::Relaxed);
        let left = count.checked_sub(1);
        let left = left.ok_or(rustls::Error::FailedToGetRandomBytes)?;
        self.0.store(left, Ordering::Relaxed);
        X25519.start()
    }

    fn name(&self) -> rustls::NamedGroup {
        rustls::NamedGroup::X25519
    }
}

/// a dial that fails before its first packet
struct Fails;

impl wire::Play for Fails {
    fn play(self, net: &mut wire::Wire<'_, '_, '_>) {
        net.pass();
        assert!(net.sent().is_empty());
        let told = "Client Broken(Tls(FailedToGetRandomBytes, 80))";
        assert_eq!(net.drive.work.host.closed, [told]);
    }
}

#[test]
fn later() {
    use dope_quic::stream::Side;
    static KEYS: Keys = Keys(atomic::AtomicU32::new(1));
    let mut provider = own();
    provider.kx_groups = vec![&KEYS];
    let config = dials(provider, &version::TLS13);
    wire::dials(Fails, config, Side::Server);
}

/// a worker that cannot lend a handshake says so at the start: it would hear every hello and answer none
#[test]
fn small() {
    for (pool, is_fine) in [(62 << 10, false), (64 << 10, true)] {
        use dope::{limit, random::Seed};
        use dope_manifold::conn;
        use dope_test::HOUSE;
        use std::num::NonZeroU32;
        let cut = limit::Purse {
            house: HOUSE,
            line: NonZeroU32::MIN,
            tails: 0,
            windows: 0,
            pool,
            workers: NonZeroU32::MIN,
        };
        let purse = conn::Purse::new(cut, &Seed::from_bytes([7; 16]));
        let plan = rig::serve(endpoint::Worker::ONE, rig::Tls::NEW, Some(&purse));
        match endpoint::Endpoint::<'_, echo::Echo<false>, 16, 100>::new(plan) {
            Ok(_) => assert!(is_fine, "{pool}"),
            Err(why) => assert!(
                matches!(why, endpoint::Start::Room) && !is_fine,
                "{pool}: {why}"
            ),
        }
    }
}
