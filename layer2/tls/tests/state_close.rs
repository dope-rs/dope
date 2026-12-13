use dope::core::executor::session::PROPAGATE;
use rustls::ServerConnection;
pub mod common;

use std::{
    cell::{Cell, RefCell},
    net::SocketAddr,
    sync::Arc,
};

use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings::claim::Needs;
use dope::core::io::socket;
use dope::manifold::app::env::Bundle;
use dope::manifold::app::receive::{Borrowed, Delivery};
use dope::manifold::network::listener;
use dope::manifold::network::listener::config::Config;
use dope::manifold::network::listener::topology::{Install, Layout};
use dope::manifold::network::wire::domain::Owner;
use dope::manifold::timing;
use dope::net::tcp::Tcp;
use dope::runtime::random;
use dope_test::{
    harness::{Executor, peer, scenario::TIMEOUT, signals::Progress as _},
    reclaim::Reports,
    turn,
};
use dope_tls::{
    config::keys::Identity,
    tls::{Tls, endpoint},
};

use common::{
    reply::{App, LEN, Mode, PREFIX, Records, Reply, Status},
    state::{QUEUES, SEED},
};

type Wire = Tls<ServerConnection>;

#[test]
fn reply_order() {
    let body: Vec<_> = (0..LEN).map(|i| (i % 251) as u8).collect();
    for (mode, body, direct) in [
        (Mode::Close, body.as_slice(), 16),
        (Mode::Local, &body, 0),
        (Mode::Local, &body, 16),
        (Mode::Peer, b"after peer EOF", 16),
    ] {
        let (received, records) = run(mode, body, direct);
        assert_eq!(received.strip_prefix(PREFIX), Some(body));
        if matches!(mode, Mode::Close) {
            assert_eq!(records.count, received.len().div_ceil(1 << 14) + 1);
            assert!(records.tail.is_empty(), "the final record is complete");
        }
    }
}

fn run(mode: Mode, body: &[u8], direct: usize) -> (Vec<u8>, Records) {
    let key = Identity::from_seed(&SEED).expect("signing key");
    let pubkey = key.public_key();
    let status = Status::default();
    let closes = status.closes.handle();
    let inputs = RefCell::new(Vec::new());
    let eofs = Cell::new(0);
    let net = Config::<Tcp> {
        max_connections: 16,
        per_ip: None,
        direct_flights: direct.into(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        backlog: socket::Backlog::fixed::<128>(),
        stream: Default::default(),
        transport: Default::default(),
        egress: Default::default(),
    };
    let net = net.try_prepare().expect("listener capacity");
    let layout = Layout::<KeyTag<0>, Delivery<Borrowed, false, false>>::new(net.connections());
    let drive = Needs::from_tree(&layout)
        .and_then(|needs| needs.resolve::<timing::Throughput>())
        .expect("driver configuration");
    let owner = Owner::<Wire, KeyTag<0>>::try_new(net.connections()).expect("TLS storage");
    let mut reports = Reports::<1>::new(drive, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let (driven, reply) = Executor((), drive.with_queues(QUEUES))
        .try_run(&mut reports, |sess, domains, seed| {
            let route = seed.split().1.split().1.rank::<0>();
            let wire = endpoint::Config::from(Arc::new(key.server().expect("server policy")));
            let Ok(endpoint) = owner.bind(wire);
            let init =
                Install::<KeyTag<0>, Bundle<Tcp, Wire, timing::Throughput>, _>::new(net, endpoint);
            let hash = random::HashState::new(sess.driver(), listener::Domain::for_listener(0));
            let watch = listener::Watch::new();
            let prepared = init
                .prepare(hash, sess.driver(), route)
                .expect("native preparation");
            let listen = prepared
                .build(
                    Reply {
                        body,
                        inputs: &inputs,
                        eofs: &eofs,
                        status: &status,
                        mode,
                    },
                    &watch,
                    sess.driver(),
                    domains,
                )
                .expect("listener installation");
            peer::Peer::at(listen.local_addr())
                .with(
                    move |socket| mode.run(socket, pubkey),
                    |client| {
                        let driven =
                            PROPAGATE.run(sess, App { listener: listen }, TIMEOUT, |app| {
                                turn::TEST.try_wait(app, &closes, 1)?;
                                Ok::<(), turn::Run>(())
                            });
                        (driven, client.finish())
                    },
                )
                .expect("spawn TLS peer")
        })
        .expect("native lifecycle");
    reports.assert_empty();
    status.check();
    assert!(
        matches!(driven, Ok(Ok(()))),
        "listener shutdown: {driven:?}"
    );
    let (closed, got, records) = reply.expect("finish native peer").expect("TLS reply");
    assert!(closed, "close_notify must precede TCP EOF");
    assert_eq!(closes.hits(), 1);
    assert_eq!(
        inputs.into_inner(),
        if matches!(mode, Mode::Local) {
            b"startafter".as_slice()
        } else {
            b"start".as_slice()
        }
    );
    if matches!(mode, Mode::Peer) {
        assert_eq!(eofs.get(), 1, "receive EOF must be delivered exactly once");
    }
    (got, records)
}
