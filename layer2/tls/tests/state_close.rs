use dope::core::executor::{Build as _, session::Session};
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
use dope::manifold::app::receive::Borrowed;
use dope::manifold::network::listener;
use dope::manifold::network::listener::config::Config;
use dope::manifold::network::listener::topology::Layout;
use dope::manifold::network::wire::domain::Owner;
use dope::manifold::timing;
use dope::net::tcp::Tcp;
use dope::runtime::random;
use dope_test::{
    fibers,
    harness::{
        peer,
        scenario::TIMEOUT,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use dope_tls::tls::{Tls, endpoint, roles::Server};

use common::{
    reply::{App, Event, LEN, Mode, PREFIX, Records, Reply},
    state::{QUEUES, signing_key},
};

type Wire = Tls<Server>;

#[test]
fn vectored_reply_drains() {
    let body: Vec<_> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let mut expected = PREFIX.to_vec();
    expected.extend_from_slice(&body);
    let (received, records) = run(Mode::Close, body, 16);
    assert_eq!(received, expected, "reply precedes authenticated EOF");
    assert_eq!(
        records.count,
        expected.len().div_ceil(1 << 14) + 1,
        "vectored boundaries must not create separate application records"
    );
    assert!(records.tail.is_empty(), "the final record is complete");
}

#[test]
fn shutdown_keeps_receiving() {
    let body: Vec<_> = (0..LEN).map(|i| (i % 251) as u8).collect();
    let mut expected = PREFIX.to_vec();
    expected.extend_from_slice(&body);
    for direct in [0, 16] {
        let (received, _) = run(Mode::Local, body.clone(), direct);
        assert_eq!(received, expected);
    }
}

#[test]
fn peer_close_keeps_writing() {
    let (received, _) = run(Mode::Peer, b"after peer EOF".to_vec(), 16);
    let mut expected = PREFIX.to_vec();
    expected.extend_from_slice(b"after peer EOF");
    assert_eq!(received, expected);
}

fn run(mode: Mode, body: Vec<u8>, direct: usize) -> (Vec<u8>, Records) {
    let key = signing_key().expect("signing key");
    let pubkey = key.public_key();
    let closes = Gate::new();
    let fault = RefCell::new(None);
    let inputs = Cell::new(Vec::new());
    let eofs = Cell::new(0);
    let observe = |event: Event| match event {
        Event::Input(mut bytes) => {
            let mut input = inputs.take();
            input.append(&mut bytes);
            inputs.set(input);
        }
        Event::Eof(true) => eofs.set(eofs.get() + 1),
        Event::Write(Ok(())) => {}
        event => {
            fault.borrow_mut().get_or_insert(event);
        }
    };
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
    let layout = Layout::<KeyTag<0>, Borrowed>::new(net.connections());
    let drive = Needs::from_tree(&layout)
        .and_then(|needs| needs.resolve::<timing::Throughput>())
        .expect("driver configuration");
    let owner = Owner::<Wire, KeyTag<0>>::try_new(net.connections()).expect("TLS storage");
    let mut reports = Reports::<1>::new(drive, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let (driven, reply) = ().run(
        drive.with_queues(QUEUES),
        (),
        owner,
        &mut reports,
        |owner, _, sess| {
            let wire = endpoint::Config::from(Arc::new(key.server().expect("server policy")));
            let Ok(endpoint) = owner.bind(wire);
            let init =
                listener::Install::<KeyTag<0>, Bundle<Tcp, Wire, timing::Throughput>, _>::new(
                    net, endpoint,
                );
            let hash = random::HashState::new(sess.driver(), listener::Domain::for_listener(0));
            let watch = listener::Watch::new();
            let prepared = init
                .prepare(hash, sess.driver())
                .expect("native preparation");
            let listen = prepared
                .build(
                    Reply {
                        body,
                        closes: closes.clone(),
                        observe: &observe,
                        mode,
                    },
                    &watch,
                    sess.driver(),
                )
                .expect("listener installation");
            peer::Peer::at(listen.local_addr())
                .with(
                    move |socket| mode.run(socket, pubkey),
                    |client| {
                        let driven =
                            Session::run_for(sess, App { listener: listen }, TIMEOUT, |app| {
                                assert_eq!(
                                    fibers::TEST.try_wait(app, &closes, 1)?,
                                    fibers::Wait::Reached,
                                );
                                Ok::<(), fibers::Run>(())
                            });
                        (driven, client.finish())
                    },
                )
                .expect("spawn TLS peer")
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports
            .events()
            .expect("reclamation observations")
            .is_empty(),
        "unexpected reclaimed completions: {reports:?}"
    );
    let fault = fault.into_inner();
    assert!(fault.is_none(), "unexpected TLS event");
    assert!(
        matches!(driven, Ok(Ok(()))),
        "listener shutdown: {driven:?}"
    );
    let (closed, got, records) = reply.expect("finish native peer").expect("TLS reply");
    assert!(closed, "close_notify must precede TCP EOF");
    assert_eq!(closes.hits(), 1);
    assert_eq!(
        inputs.take(),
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
