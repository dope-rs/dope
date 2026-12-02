pub mod common;

use std::{sync::Arc, time::Duration};

use common::{Signer, fiber::client::sessions, times::Fixed};
use dope_tls::{config::Ext as _, tls::client::Plan};
use rustls::{
    ClientConfig, HandshakeKind, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, UnixTime},
};

#[test]
fn clones_resume() {
    let signer = Signer::new([9; 32]);
    let cert = CertificateDer::from(
        signer
            .certificate("host.local", rcgen::CertificateParams::default())
            .expect("signed certificate"),
    );
    let mut roots = RootCertStore::empty();
    roots.add(cert.clone()).expect("trust anchor");
    let clock = Arc::new(Fixed(UnixTime::since_unix_epoch(Duration::from_secs(
        1_735_689_600,
    ))));
    let mut config = ClientConfig::try_tls13()
        .expect("client builder")
        .with_root_certificates(roots)
        .with_no_client_auth();
    config.time_provider = clock.clone();
    let plan = Plan::new(Arc::new(config), "host.local".try_into().expect("name"));
    let mut server = ServerConfig::try_tls13()
        .expect("server builder")
        .with_no_client_auth()
        .with_single_cert(vec![cert], signer.key())
        .expect("server identity");
    server.time_provider = clock;

    sessions(
        server,
        [
            (plan.clone(), Some(HandshakeKind::Full)),
            (plan, Some(HandshakeKind::Resumed)),
        ],
        None,
    );
}
