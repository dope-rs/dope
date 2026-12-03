use dope::{
    core::driver::settings::Receive,
    core::executor::{Build as _, session::Session},
    manifold::network::listener::{Domain, Watch},
    runtime::random::HashState,
};
use dope_core::driver::route::KeyTag;
use dope_test::harness::{GUARD, scenario};
pub mod common;

use std::rc::Rc;

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{FrameworkTag, SLOT_MASK, Tag, kind};
use dope::core::driver::settings;
use dope::core::driver::settings::claim::Needs;
use dope::core::driver::storage::Value;
use dope::core::executor::drive;
use dope::core::io::socket;
use dope::core::io::socket::Backlog;
use dope::manifold::network::wire::{Identity, terminal};
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    client,
    server::{Config, Listener, Plan},
};
use dope_test::{
    fibers,
    harness::{peer::Peer, signals::Gate},
    reclaim::Reports,
};
use o3::buffer::write::consume::Consume as _;

use crate::common::network::fair::*;

#[test]
fn capacity_before_build() {
    let max = Capacity::try_from(SLOT_MASK as usize).expect("maximum route capacity");
    let listen = Plan::<Identity>::new(max, Identity);
    let dial = client::Plan::<Tcp, Identity>::new(max, Identity);
    assert!(Needs::from_tree(&listen).is_ok());
    assert!(Needs::from_tree(&dial).is_ok());
}

#[test]
fn hoarder_yields_to_peer() {
    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("reserve listener");
    let addr = bound.local_addr();
    let seen = Gate::new();
    let owner = Endpoint::try_new(seen.clone()).expect("fairness receive slots");
    let limits = Rc::clone(&owner.limits);
    let plan = Plan::<PooledWire>::new(Capacity::fixed::<MAX_CONN>(), owner);
    let config = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("listener driver configuration must succeed");
    assert!((config.file_slots().accept().count()) == (Capacity::fixed::<MAX_CONN>().entries()));
    assert!(
        (config.file_slots().outbound()) == (<Balanced as settings::Profile>::FILES.outbound())
    );
    let mut reports = Reports::<_>::new(config, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);

    {
        ().run(
            config.with_receive(Receive::fixed::<1024, 1>()),
            Value::new(plan),
            (),
            &mut reports,
            move |(), loan, core| {
                let hash = HashState::new(core.driver(), Domain::DEFAULT);
                let plan = loan.pinned().get_ref();
                let store = plan.try_build(core.driver().storage())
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
                            bind: addr,
                            backlog: Backlog::fixed::<16>(),
                            stream: Default::default(),
                            transport: Default::default(),
                            egress: Default::default(),
                            bound,
                            wire: end,
                        },
                        |cause| cause.eliminate(),
                        hash,
                        &watch,
                        core.driver(),
                    )
                    .expect("listener must bind");
                    let pool = server.handle();
                    let result = Session::run_for(core, server, scenario::TIMEOUT,
                        |app| -> Result<(), drive::Error> {
                            let hoarder = Peer::at(addr).try_connect().expect("connect hoarder");
                            let peer = Peer::at(addr).try_connect().expect("connect probe");
                            for peer in [&hoarder, &peer] {
                                peer.set_nodelay(true).expect("peer NODELAY");
                                peer.read_wait(Some(GUARD)).expect("peer read timeout");
                                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                            }
                            hoarder.write_all(&[b'H'; QUEUE_CAP]).expect("fill receive queue");
                            let bulk = app.drive(
                                dope_fiber::fiber!('_ => async move { pool.accept().await }),
                            )?;
                            assert!(bulk.is_ok(), "accept hoarder");
                            let mut probe = (app.drive(
                                dope_fiber::fiber!('_ => async move { pool.accept().await }),
                            )?).ok().expect("accept probe");
                            fibers::TEST.try_wait(app, &seen, QUEUE_CAP as u32).expect("bounded progress");
                            peer.write_all(b"P").expect("probe peer must remain connected");
                            app.drive( dope_fiber::fiber!('_ => async move {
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
                            Ok(())
                        },
                    );
                    let result = result.expect("application teardown must succeed");
                    result.expect("fairness fiber stalled");
                }
            },
            |result| result.expect("listener port storage must initialize"),
        );
        assert!(
            reports
                .events()
                .expect("reclamation observations")
                .is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    };
    let limits = limits.get().expect("wire bootstrap limits observed");
    assert!(limits.retained().into_raw() >= QUEUE_CAP);
    assert_eq!(limits.receive_len().into_nonzero().get(), 1);
}
