use dope_core::{Backend, dope_sys::io::socket::option::Source as _, executor::session::PROPAGATE};
use dope_test::harness::peer::Error;
use std::net::Shutdown;

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{Id, KeyTag};
use dope::core::io::socket;
use dope::core::io::socket::Backlog;
use dope::core::{
    driver::{settings::claim::Needs, storage::Value},
    executor::Build as _,
};
use dope::manifold::network::conn::event::SendFailure;
use dope::manifold::network::listener::{Domain, Watch};
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    error::{
        Write,
        read::{Edge, Read},
    },
    server::{Config, Listener, Plan},
};
use dope_test::{
    harness::{GUARD, peer::Peer, scenario},
    reclaim::Reports,
};

pub mod common;

use common::network::rounds::CopyTo as _;
use dope::runtime::random::HashState;

#[test]
fn writes_after_eof() {
    let held = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("listener address");
    let addr = held.local_addr();
    let plan = Plan::<Identity>::new(Capacity::fixed::<1>(), Identity);
    let setup = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("driver configuration");
    let mut reports = Reports::new(setup, [Id::fixed::<0>()]);
    ().run(
        setup,
        Value::new(plan),
        (),
        &mut reports,
        |(), loan, core| {
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let storage = loan
                .pinned()
                .get_ref()
                .try_build(core.driver().storage())
                .expect("listener port");
            {
                let watch = Watch::new();
                let listener = Listener::<KeyTag<0>, Tcp, Identity, _>::adopt(
                    &storage,
                    Config {
                        direct_flights: 0.into(),
                        bind: addr,
                        backlog: Backlog::fixed::<1>(),
                        stream: Default::default(),
                        transport: Default::default(),
                        egress: Default::default(),
                        bound: held,
                        wire: Identity,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    core.driver(),
                )
                .expect("listener installation");
                let peer = Peer::at(addr).try_read(GUARD).expect("peer connection");
                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                peer.set_nodelay(true).expect("peer no delay");
                peer.write_all(b"tail").expect("peer tail");
                peer.shutdown(Shutdown::Write).expect("peer EOF");
                let handle = listener.handle();
                PROPAGATE
                    .run(core, listener, scenario::TIMEOUT, |app| {
                        app.drive((), dope_fiber::fiber!('_ => async move {
                            let mut io = handle.accept().await.ok().expect("accept");
                            let mut tail = Vec::new();
                            while let Some(mut chunk) = io.read().await.ok().expect("receive") {
                                chunk.try_copy_to(&mut tail, usize::MAX).expect("consume tail");
                            }
                            assert_eq!(tail, b"tail");
                            assert!(matches!(io.read().await, Ok(None)));
                            io.write_all(b"o").await.ok().expect("first write after EOF");
                            io.write_all(b"k").await.ok().expect("second write after EOF");
                            let mut response = [0; 2];
                            peer.read_exact(&mut response).expect("reply after EOF");
                            assert_eq!(&response, b"ok");
                            Backend::reset::<Error>(&peer).expect("reset on close");
                            drop(peer);
                            assert!(matches!(io.write_all(b"x").await,
                                Err(Write::ConnectionFailed { payload: Some(payload) })
                                    if payload.as_ref() == b"x"
                            ));
                            assert!(matches!(io.read().await,
                                Err(Read::Edge(Edge::Transmit(dope::manifold::network::listener::conn::Transmit::Send(dope::manifold::client::conn::Transmit::Io(SendFailure::Queued(error))))))
                                    if error.is_pipe() || error.is_reset()
                            ));
                            assert!(matches!(io.read().await, Ok(None)));
                        }))
                    })
                    .expect("listener lifecycle")
                    .expect("listener progress");
            }
        },
        |native| native.expect("driver lifecycle"),
    );
    reports.assert_empty();
}
