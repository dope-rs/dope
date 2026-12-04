pub mod common;

use std::{sync::Arc, time::Duration};

use common::{Signer, fiber::client::Case, times::Fixed};
use dope_tls::{config::Ext as _, tls::client::Plan};
use rustls::{
    ClientConfig, HandshakeKind, RootCertStore, ServerConfig,
    pki_types::{CertificateDer, ServerName, UnixTime},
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
    let plan = Plan::from((
        Arc::new(config),
        ServerName::try_from("host.local").expect("name"),
    ));
    let mut server = ServerConfig::try_tls13()
        .expect("server builder")
        .with_no_client_auth()
        .with_single_cert(vec![cert], signer.key())
        .expect("server identity");
    server.time_provider = clock;

    let (reports, peer) = Case {
        server,
        plans: [
            (plan.clone(), Some(HandshakeKind::Full)),
            (plan, Some(HandshakeKind::Resumed)),
        ],
    }
    .run(None, |native| {
        assert!(
            matches!(&native,
                Ok(Ok(Ok(Ok(Ok((bytes, rejected))))))
                    if rejected.unwrap_or(bytes.as_slice() == b"x")
            ),
            "TLS session: {native:?}"
        );
    })
    .expect("native TLS peer started");
    for report in reports {
        assert!(
            matches!(&report, Ok(Ok(Ok(events))) if events.is_empty()),
            "native retirement: {report:?}"
        );
    }
    peer.expect("peer joined").expect("native TLS peer");
}
