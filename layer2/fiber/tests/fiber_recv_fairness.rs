use dope::{
    core::driver::settings::Receive,
    core::executor::session::PROPAGATE,
    manifold::network::listener::{Domain, Watch},
    runtime::random::HashState,
};
use dope_core::driver::route::KeyTag;
use dope_fiber::session::Drive as _;
use dope_test::harness::{Executor, GUARD, scenario};
use dope_test::turn::Reach as _;
pub mod common;
use common::First;

use std::rc::Rc;

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{FrameworkTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::executor::drive;
use dope::core::io::socket;
use dope::manifold::network::wire::terminal;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    error::read::{Local, Read},
    server::{Config, Listener, Plan},
};
use dope_test::harness::{peer::Peer, signals::Gate};
use o3::buffer::write::consume::Consume as _;

use crate::common::network::{fair::*, rounds::client::Runtime as _};

#[test]
fn hoarder_yields_to_peer() {
    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("reserve listener");
    let addr = bound.local_addr();
    let seen = Gate::new();
    let owner = Endpoint::try_new(seen.clone()).expect("fairness receive slots");
    let limits = Rc::clone(&owner.limits);
    let plan = Plan::<PooledWire>::new(Capacity::fixed::<MAX_CONN>(), owner);
    let config = plan.try_config().expect("listener config");
    assert!((config.file_slots().accept().count()) == (Capacity::fixed::<MAX_CONN>().entries()));
    assert!(
        (config.file_slots().outbound()) == (<Balanced as settings::Profile>::FILES.outbound())
    );
    Executor::audit(
        config.with_receive(Receive::fixed::<1024, 1>()),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |core, domains, seed| {
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let store = plan
                .try_build(core.driver().storage())
                .expect("listener port must initialize");
            let end = match plan.wire_domain().bind(()) {
                Ok(end) => end,
                Err(never) => match never {},
            };
            {
                let watch = Watch::new();
                let server = Listener::<KeyTag<0>, Tcp, PooledWire, _>::adopt(
                    &store,
                    Config {
                        direct_flights: 0.into(),
                        stream: Default::default(),
                        egress: Default::default(),
                        bound,
                        wire: end,
                    },
                    |cause| cause.eliminate(),
                    hash,
                    &watch,
                    core.driver(),
                    (First::route(seed), domains),
                )
                .expect("listener must bind");
                let pool = server.handle();
                let result = PROPAGATE.run(core, server, scenario::TIMEOUT,
                        |app| -> Result<(), drive::Error> {
                            let hoarder = Peer::at(addr).try_connect().expect("connect hoarder");
                            let mut bulk = app.drive((), pool.accept())?.ok().expect("accept hoarder");
                            let peer = Peer::at(addr).try_connect().expect("connect probe");
                            let mut probe = app.drive((), pool.accept())?.ok().expect("accept probe");
                            for peer in [&hoarder, &peer] {
                                peer.set_nodelay(true).expect("peer NODELAY");
                                peer.read_wait(Some(GUARD)).expect("peer read timeout");
                                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                            }
                            hoarder.write_all(&[b'H'; QUEUE_CAP]).expect("fill receive queue");
                            app.reach(&seen, QUEUE_CAP as u32);
                            peer.write_all(b"P").expect("probe peer must remain connected");
                            app.drive( (), dope_fiber::fiber!('_ => async move {
                                {
                                    let read = probe.read().await;
                                    assert!(read.is_ok(), "read typed probe input: {:?}",
                                        read.as_ref().err().map(|error| error.map_ref(terminal::Error::causes)));
                                    let mut request = read.ok().flatten().expect("probe input before EOF");
                                    assert_eq!(request.as_ref(), b"P");
                                    assert_eq!(request.consume_max(1), 1);
                                }
                                let reply = probe.write_all(b"R").await;
                                assert!(reply.is_ok(), "write typed probe reply");
                            }))?;
                            let mut reply = [0; 1];
                            peer.read_exact(&mut reply).expect("read probe reply");
                            assert_eq!(reply, [b'R']);
                            for _ in 1..QUEUE_CAP {
                                let held = app.drive((), bulk.read())?.ok().flatten().expect("bulk byte");
                                assert_eq!(held.as_ref(), b"H");
                            }
                            assert!(matches!(
                                app.drive((), bulk.read())?,
                                Err(Read::Local(Local::RetentionExhausted))
                            ));
                            assert!(matches!(app.drive((), bulk.read())?, Ok(None)));
                            Ok(())
                        },
                    );
                let result = result.expect("application teardown must succeed");
                result.expect("fairness fiber stalled");
            }
        },
    );
    let limits = limits.get().expect("wire bootstrap limits observed");
    assert!(limits.retained().into_raw() >= QUEUE_CAP);
    assert_eq!(limits.receive_len().into_nonzero().get(), 1);
}
