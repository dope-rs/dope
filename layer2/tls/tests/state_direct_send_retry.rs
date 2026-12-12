use dope::core::executor::session::PROPAGATE;
use rustls::ServerConnection;
pub mod common;

use std::{
    array,
    cell::{Cell, RefCell},
    num::NonZero,
    sync::Arc,
    time::Duration,
};

use dope::core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope::core::driver::settings::claim::Needs;
use dope::core::executor::{drive, session};
use dope::core::io::socket;
use dope::manifold::app::env::Bundle;
use dope::manifold::app::receive::{Borrowed, Delivery};
use dope::manifold::network::conn::egress::Pending;
use dope::manifold::network::listener;
use dope::manifold::network::listener::config::Config;
use dope::manifold::network::listener::handler;
use dope::manifold::network::listener::topology::Layout;
use dope::manifold::network::wire::domain::Owner;
use dope::manifold::timing;
use dope::net::link::egress;
use dope::net::tcp::Tcp;
use dope::runtime::random;
use dope_test::harness::Executor;
use dope_test::{
    fibers,
    harness::{
        GUARD, peer,
        scenario::TIMEOUT,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use dope_tls::{
    config::keys::Identity,
    tls::{Tls, endpoint},
};
use o3::buffer::{resident, storage, write::Sink as _};

use common::{
    reply::{CAPACITY_BODY, Capacity, Change, Event, Mode, PREFIX, Reply},
    state::{QUEUES, SEED},
};

type Wire = Tls<ServerConnection>;

#[test]
fn released_direct() {
    for forced in [false, true] {
        let key = Identity::from_seed(&SEED).expect("signing key");
        let pubkey = key.public_key();
        let body = CAPACITY_BODY;
        let ready = Gate::new();
        let closes = Gate::new();
        let inputs = Cell::new(0);
        let writes = Cell::new(0);
        let started = Gate::new();
        let released = Cell::new([false; 2]);
        let forcing = Cell::new(false);
        let fault = RefCell::new(None);
        let observe = |event: Event| match event {
            Event::Input(bytes) => {
                assert_eq!(bytes, b"start");
                inputs.set(inputs.get() + 1);
            }
            Event::Write(Ok(())) => writes.set(writes.get() + 1),
            event => {
                fault.borrow_mut().get_or_insert(event);
            }
        };
        let net = Config::<Tcp> {
            max_connections: 3,
            per_ip: None,
            direct_flights: if forced { 0.into() } else { 2.into() },
            bind: ([127, 0, 0, 1], 0).into(),
            backlog: socket::Backlog::fixed::<2>(),
            stream: Default::default(),
            transport: Default::default(),
            egress: if forced {
                egress::Config::shared(egress::Credit::fixed::<4, 65536>())
            } else {
                egress::Config::shared(egress::Credit::fixed::<0, 0>())
            },
        }
        .try_prepare()
        .expect("listener capacity");
        let layout = Layout::<KeyTag<0>, Delivery<Borrowed, false, false>>::new(net.connections());
        let drive = Needs::from_tree(&layout)
            .and_then(|needs| needs.resolve::<timing::Throughput>())
            .expect("driver configuration");
        let mut reports = Reports::<1>::new(drive, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
        let (driven, replies) = Executor((), drive.with_queues(QUEUES))
            .try_run(
                &mut reports,
                |sess, domains: &mut (resident::Domain, ()), seed| {
                    let (seed, routes) = seed.split();
                    let route = routes.split().1.rank::<0>();
                    let owner =
                        Owner::<Wire, KeyTag<0>>::try_new(net.connections()).expect("TLS storage");
                    let targets = Cell::new([None; 2]);
                    let armed = Cell::new(false);
                    let budget = domains
                        .0
                        .try_budget(2 * body.len(), seed.split().1)
                        .expect("output resident domain")
                        .any();
                    let bodies = array::from_fn(|_| {
                        let charge = budget.try_charge(body.len()).expect("admitted output");
                        let mut bytes =
                            storage::Owned::try_charge(charge).expect("resident output storage");
                        bytes.write_slice(body).expect("initialized reply");
                        storage::Shared::<resident::State<'_>>::from(bytes)
                    });
                    let starts = bodies.each_ref().map(|body| body.as_ref().as_ptr());
                    let held =
                        || released.get().into_iter().filter(|&done| !done).count() * body.len();
                    let capacity = |event: Change<'_>| match event {
                        Change::Ready(pending) => {
                            assert!(matches!(pending, Pending::Absent));
                        }
                        Change::Activated(index) => {
                            started.hit();
                            assert!(!released.get()[index], "admission retains this owner");
                            if !forced {
                                assert_eq!(
                                    released.get(),
                                    [false; 2],
                                    "both owners precede CQ settlement"
                                );
                            }
                            assert_eq!(writes.get(), started.hits());
                        }
                        Change::Released {
                            index,
                            body: returned,
                            resident,
                            cause,
                        } => {
                            let expected = if forcing.get() {
                                handler::Disposition::Closed
                            } else {
                                handler::Disposition::Sent
                            };
                            assert!(cause == expected, "release disposition for peer {index}");
                            assert_eq!(returned.as_ptr(), starts[index]);
                            assert_eq!(returned, body);
                            let mut done = released.get();
                            assert!(!done[index], "one release per output owner");
                            assert_eq!(resident, body.len());
                            assert_eq!(budget.resident(), held());
                            done[index] = true;
                            released.set(done);
                        }
                    };
                    let wire =
                        endpoint::Config::from(Arc::new(key.server().expect("server policy")))
                            .with_send(NonZero::<usize>::MIN);
                    let Ok(endpoint) = owner.bind(wire);
                    let init = listener::Install::<
                        KeyTag<0>,
                        Bundle<Tcp, Wire, timing::Throughput>,
                        _,
                    >::new(net, endpoint);
                    let hash =
                        random::HashState::new(sess.driver(), listener::Domain::for_listener(0));
                    let app = Capacity {
                        reply: Reply {
                            body: Vec::new(),
                            closes: closes.clone(),
                            observe: &observe,
                            mode: Mode::Close,
                        },
                        bodies: bodies.map(Some),
                        targets: &targets,
                        armed: &armed,
                        ready: ready.clone(),
                        observe: &capacity,
                    };
                    let watch = listener::Watch::new();
                    let prepared = init
                        .prepare::<_, _, _>(hash, sess.driver(), route)
                        .expect("native preparation");
                    let listen = prepared
                        .build(app, &watch, sess.driver(), &mut domains.1)
                        .expect("listener installation");
                    peer::Peer::at(listen.local_addr())
                        .with_many::<2, _, _>(
                            move |sockets| Capacity::exchange(sockets, pubkey),
                            |client| {
                                let driven = PROPAGATE.run(
                                    sess,
                                    listen,
                                    if forced { Duration::ZERO } else { TIMEOUT },
                                    |app| {
                                        let harness = fibers::Harness::new(GUARD);
                                        harness.try_wait(app, &ready, 2)?;
                                        assert_eq!(writes.get(), 0);
                                        armed.set(true);
                                        for target in targets.get() {
                                            target.expect("established peer target").wake();
                                        }
                                        if forced {
                                            harness.try_wait(app, &started, 2)?;
                                            assert!(
                                                released.get().contains(&false),
                                                "force shutdown with an admitted owner"
                                            );
                                            assert_eq!(budget.resident(), held());
                                            forcing.set(true);
                                        } else {
                                            harness.try_wait(app, &closes, 2)?;
                                        }
                                        Ok::<(), fibers::Run>(())
                                    },
                                );
                                assert_eq!(
                                    budget.resident(),
                                    0,
                                    "native quiescence releases the last output owner"
                                );
                                (driven, client.finish())
                            },
                        )
                        .expect("spawn TLS peers")
                },
            )
            .expect("native lifecycle");
        let fault = fault.into_inner();
        assert!(fault.is_none(), "unexpected TLS event");
        if forced {
            assert!(
                matches!(
                    &driven,
                    Err(session::Error::Quiesce {
                        output: Ok(()),
                        drive: drive::Error::QuiescenceTimeout,
                        disarm: None,
                    })
                ),
                "forced listener cleanup: {driven:?}"
            );
            drop(replies.expect("join quiesced TLS peers"));
        } else {
            assert!(
                matches!(driven, Ok(Ok(()))),
                "listener shutdown: {driven:?}"
            );
            let replies = replies.expect("finish native peers").expect("TLS replies");
            let mut expected = PREFIX.to_vec();
            expected.extend_from_slice(body);
            for (closed, got, _) in replies {
                assert!(closed, "close_notify precedes TCP EOF");
                assert_eq!(got, expected);
            }
        }
        let events = reports.events().expect("reclamation observations");
        if !forced {
            assert!(
                events.is_empty(),
                "unexpected reclaimed completions: {reports:?}"
            );
        }
        assert_eq!(inputs.get(), 2, "peers send only their readiness records");
        assert_eq!(started.hits(), 2);
        assert_eq!(released.get(), [true; 2]);
        if !forced {
            assert_eq!(closes.hits(), 2);
        }
    }
}
