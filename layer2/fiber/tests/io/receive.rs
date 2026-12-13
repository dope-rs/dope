use crate::common::First;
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

use dope::core::driver::route::table::conn::Capacity;
use dope::core::driver::route::{FrameworkTag, Tag, kind};
use dope::core::driver::settings;
use dope::core::executor::drive;
use dope::core::io::socket;
use dope::manifold::network::wire::{domain, terminal};
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{
    error::read::{Buffer, Edge, Local, Read},
    read,
    server::{Config, Listener, Plan},
};
use dope_test::harness::{
    peer::Peer,
    signals::{Gate, LocalGate},
};
use o3::buffer::write::consume::Consume as _;

use crate::common::network::{fair::*, rounds::client::Runtime as _};

#[test]
fn hoarder_yields_to_peer() {
    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("reserve listener");
    let addr = bound.local_addr();
    let seen = Gate::new();
    let owner = PooledWire::try_new(seen.clone()).expect("fairness receive slots");
    let owner = domain::Owner::<PooledWire, KeyTag<0>>::new(owner);
    let plan = Plan::new(Capacity::fixed::<MAX_CONN>());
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
            let end = match owner.bind(()) {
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
}

#[test]
fn retains_both_failures() {
    use crate::common::network::rounds::client::fault::{
        Context, Error,
        read::{BUFFER_CAP, Buffered, TERMINAL_AFTER_BUFFER_CAP, Wire},
    };
    use std::num::NonZero;

    const CAUSE: &str = "domain-borrowed terminal failure";
    const DATA: &[u8] = &[b'p'; TERMINAL_AFTER_BUFFER_CAP];
    let bound = socket::Listener::bind(([127, 0, 0, 1], 0).into()).expect("reserve listener");
    let addr = bound.local_addr();
    let plan = Plan::new(Capacity::fixed::<1>())
        .with_receive(read::Config {
            slots: NonZero::new(256).expect("slots"),
            chunks: NonZero::new(256).expect("chunks"),
            bytes: NonZero::new(BUFFER_CAP as u32).expect("bytes"),
        })
        .expect("receive plan");
    Executor::audit(
        plan.try_config().expect("listener config"),
        [<FrameworkTag<kind::Any> as Tag>::ROUTE],
        |core, (signal, domains): &mut (LocalGate, ()), seed| {
            let seen = signal.handle();
            let hash = HashState::new(core.driver(), Domain::DEFAULT);
            let store = plan
                .try_build(core.driver().storage())
                .expect("listener port");
            let watch = Watch::new();
            let listener = Listener::<KeyTag<0>, Tcp, Wire<Buffered>, _>::adopt(
                &store,
                Config {
                    direct_flights: 0.into(),
                    stream: Default::default(),
                    egress: Default::default(),
                    bound,
                    wire: domain::Local::new((Context(CAUSE), seen)),
                },
                |cause| cause.eliminate(),
                hash,
                &watch,
                core.driver(),
                (First::route(seed), domains),
            )
            .expect("listener");
            let pool = listener.handle();
            PROPAGATE
                .run(core, listener, scenario::TIMEOUT, |app| {
                    let peer = Peer::at(addr).try_connect().expect("connect");
                    let mut io = app.drive((), pool.accept())?.ok().expect("accept");
                    peer.write_wait(Some(GUARD)).expect("write timeout");
                    peer.write_all(DATA).expect("capacity payload");
                    app.reach(&seen, 1);
                    let mut bytes = 0;
                    let error = loop {
                        match app.drive((), io.read())? {
                            Ok(lease) => bytes += lease.expect("premature EOF").remaining(),
                            Err(error) => break error,
                        }
                    };
                    let closed = app.drive((), io.read())?;
                    assert!(bytes <= BUFFER_CAP);
                    assert!(matches!(error,
                        Read::LocalThenEdge {
                            local: Local::BufferedBytesTooLarge { actual, maximum },
                            edge: Edge::Wire(error),
                        } if actual == Buffer::new(TERMINAL_AFTER_BUFFER_CAP as u64)
                            && maximum == Buffer::new(BUFFER_CAP as u64)
                            && matches!(error.causes(), (Error::Protocol(CAUSE), None))
                    ));
                    assert!(matches!(closed, Ok(None)));
                    Ok::<_, drive::Error>(())
                })
                .expect("listener teardown")
                .expect("progress");
        },
    );
}
