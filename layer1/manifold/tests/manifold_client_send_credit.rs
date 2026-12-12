use {
    crate::common::manifold::client::{
        Report,
        send::{
            Profile,
            requests::{self, Requests},
        },
    },
    dope_core::{
        driver::route::{Id, lease::Claim},
        executor::session::PROPAGATE,
    },
    dope_manifold::app::env::Bundle,
    dope_net::{link::egress, tcp::Tcp},
    dope_test::harness::{
        GUARD,
        observe::Trace,
        peer,
        signals::{Gate, Progress as _},
    },
    o3::depot::queue::pool::fair,
    std::{array, cell::Cell, net::Ipv4Addr, rc::Rc, time::Duration},
};
pub mod common;
use dope_test::fibers::Reach as _;
use dope_test::harness::Executor;

#[test]
fn credit_grants_source() {
    use dope_core::driver::{route::table::conn::Capacity, settings};
    use dope_manifold::{
        client::{attempt, conn::engine, side},
        network::wire::Identity,
        service::bindings::failures,
    };
    use dope_net::Transport as _;
    use o3::depot::capacity;

    use crate::common::scenario::case::attempt::Mailbox;

    let servers: [_; 4] = array::from_fn(|_| {
        peer::TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind peer")
    });
    let addrs = servers
        .each_ref()
        .map(|acceptor| acceptor.local_addr().expect("peer address"));
    let mut peers: Option<[peer::Stream<'static>; 4]> = None;
    let conn = Gate::new();
    let moved = Gate::new();
    let order = Rc::new(Trace::new());
    let admitted = Rc::new(Trace::new());
    let next = Rc::new(Cell::new(0));
    let sent = Gate::new();
    let audit = Rc::new(Report::default());
    let config = settings::Config::for_profile::<Profile<2000>>();
    Executor::stored(
        config,
        Mailbox::<()>::new(capacity::Count::new(4)),
        [Id::fixed::<0>()],
        |storage, core, _: &mut (), seed| {
            let source = storage.pinned().get_ref();
            let attempts: [_; 4] = array::from_fn(|index| {
                let target =
                    attempt::StreamTarget::new(&addrs[index], Tcp::options(Default::default()));
                source
                    .try_reserve()
                    .expect("attempt slot")
                    .start(index as u64, target)
            });
            let app = audit.case(requests::Lane {
                requests: Requests {
                    pending: fair::Lanes::try_new(
                        fair::Plan::new(4, 4).expect("request lanes"),
                        &core.driver().regions().0,
                    )
                    .expect("source storage"),
                    assigned: Default::default(),
                    peers: [None; 4],
                    next: next.clone(),
                    order: order.clone(),
                    admitted: admitted.clone(),
                },
                conn: conn.clone(),
                moved: moved.clone(),
                sent: sent.clone(),
            });
            let native =
                engine::Machine::<_, _, _, Bundle<Tcp, Identity, Profile<2000>>, _, _>::prepare(
                    Identity,
                    ((), failures::Root, app),
                    source,
                    side::Disabled,
                    (
                        side::Capacities::standard(Capacity::fixed::<4>()),
                        egress::Config::shared(egress::Credit::fixed::<3, 10>()),
                        None,
                    ),
                    Claim::new(common::route(seed).split().1).0,
                    core.driver(),
                )
                .expect("install client");

            PROPAGATE
                .run(core, native, Duration::from_secs(2), |app| {
                    app.reach(&conn, 4);
                    let peers = peers.insert(array::from_fn(|index| {
                        servers[index]
                            .accept_for(GUARD)
                            .expect("accept peer")
                            .expect("connected peer")
                    }));
                    for peer in peers.iter() {
                        peer.set_nodelay(true).expect("TCP_NODELAY");
                        peer.read_wait(Some(GUARD)).expect("read deadline");
                        peer.write_wait(Some(GUARD)).expect("write deadline");
                    }
                    app.reach(&moved, 4);
                    app.reach(&sent, 4);
                    for (&(address, marker), &length) in admitted
                        .values()
                        .expect("admitted requests")
                        .iter()
                        .zip(order.values().expect("request order").iter())
                    {
                        let peer = &peers[addrs
                            .iter()
                            .position(|expected| *expected == address)
                            .expect("connected endpoint")];
                        let mut bytes = [0; 8];
                        let bytes = &mut bytes[..length];
                        peer.read_exact(bytes).expect("read request");
                        assert!(bytes.iter().all(|byte| *byte == marker));
                    }
                })
                .expect("client teardown");
            for attempt in attempts {
                let _ = attempt.cancel();
            }
        },
    );
    assert!(matches!(audit.faults.values().as_deref(), Ok([])));
    assert_eq!(audit.cancelled.get(), Some(0));
    assert_eq!(next.get(), 4);
    assert_eq!(moved.hits(), 4);
    assert_eq!(sent.hits(), 4);
    assert_eq!(admitted.values().expect("admitted requests").len(), 4);
}
