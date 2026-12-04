use dope_tls::config::keys::Identity;
pub mod common;

use std::sync::Arc;

use common::{
    fiber::client::Case,
    state::{SEED, name},
};
use dope_tls::tls::client::Plan;
use rustls::{HandshakeKind, client::Resumption, server::ServerSessionMemoryCache};

#[test]
fn cloned_plan_policy() {
    let key = Identity::from_seed(&SEED).expect("server identity");
    let pubkey = key.public_key();
    let mut server = key.server().expect("server config");
    server.send_tls13_tickets = 2;
    server.session_storage = ServerSessionMemoryCache::new(8);
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    let mut config = Identity::client(pubkey).expect("client config");
    config.resumption = Resumption::in_memory_sessions(16);
    config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
    let plan = Plan::from((Arc::new(config), name()));
    let mut config = Identity::client(pubkey).expect("separate client config");
    config.resumption = Resumption::in_memory_sessions(16);
    config.alpn_protocols = vec![b"http/1.1".to_vec(), b"h2".to_vec()];
    let separate = Plan::from((Arc::new(config), name()));
    let mut config = Identity::client(pubkey).expect("unmatched client config");
    config.alpn_protocols = vec![b"other".to_vec()];
    let other = Plan::from((Arc::new(config), name()));

    let (reports, peer) = Case {
        server,
        plans: [
            (plan.clone(), Some(HandshakeKind::Full)),
            (plan, Some(HandshakeKind::Resumed)),
            (separate, Some(HandshakeKind::Full)),
            (other, None),
        ],
    }
    .run(Some(b"h2"), |native| {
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
