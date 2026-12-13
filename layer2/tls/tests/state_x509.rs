pub mod common;

use std::{process::Termination, sync::Arc};

use common::{fiber::client, state::certs::Kind, times::Clock};
use dope_tls::tls::client::Plan;
use rustls::{HandshakeKind, pki_types::ServerName};

#[test]
fn clones_resume() -> impl Termination {
    let (roots, mut server) = Kind::trusted().expect("server identity");
    let clock = Arc::new(Clock::VALID);
    let plan = Plan::from((
        Arc::new(clock.clone().client(roots).expect("fixed clock")),
        ServerName::try_from("host.local").expect("name"),
    ));
    server.time_provider = clock;
    client::Case {
        server,
        plans: [
            (plan.clone(), Some(HandshakeKind::Full)),
            (plan, Some(HandshakeKind::Resumed)),
        ],
    }
    .run(None)
}
