use std::{
    net::{Ipv4Addr, Shutdown},
    rc::Rc,
    task::Poll,
};

use dope::{
    core::{
        driver::{
            route::{Id, table::conn::Capacity},
            settings::{Receive, claim::Needs},
        },
        executor::{Build as _, drive, session::PROPAGATE, task::PollFn},
    },
    manifold::{network::wire::domain::Local, timing::Balanced},
    net::tcp::Tcp,
};
use dope_fiber::net::client::Plan;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        peer::{self, TcpAcceptor},
        scenario,
        signals::Progress as _,
    },
    reclaim::Reports,
};
use o3::buffer::write::consume::Consume as _;

pub mod common;
use common::network::rounds::{
    CopyTo as _,
    client::{
        MAX_CONN,
        gated::{Probe, Wire},
    },
};

#[test]
fn retained_receive() {
    const CASES: [(Capacity, Option<Receive>, &[u8]); 4] = [
        (Capacity::fixed::<MAX_CONN>(), None, b"PONG-gated"),
        (
            Capacity::fixed::<MAX_CONN>(),
            Some(Receive::fixed::<64, 1024>()),
            &[b'R'; 32 * 1024],
        ),
        (
            Capacity::fixed::<1>(),
            Some(Receive::fixed::<8, 1024>()),
            &[b'Q'; 1024],
        ),
        (
            Capacity::fixed::<1>(),
            Some(Receive::fixed::<8, 1024>()),
            &[b'W'; 1024],
        ),
    ];
    for (case, (capacity, receive, response)) in CASES.into_iter().enumerate() {
        let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
        let addr = listener.local_addr().expect("address");
        let probe = Rc::new(Probe::default());
        let plan = Plan::<Tcp, Wire>::new(capacity, ());
        let mut config = Needs::from_tree(&plan)
            .and_then(|needs| needs.resolve::<Balanced>())
            .expect("driver configuration");
        if let Some(receive) = receive {
            config = config.with_receive(receive);
        }
        let mut reports = Reports::new(config, [Id::fixed::<0>()]);
        ().run(
            config,
            (),
            plan,
            &mut reports,
            |plan, _, core| {
                let store = plan
                    .try_build(core.driver().storage())
                    .expect("client port storage");
                let link = store
                    .machine_in(Local::new(Rc::clone(&probe)), core.driver())
                    .expect("gated connector");
                let conn = store.handle();
                PROPAGATE
                    .run_for(core, link, scenario::TIMEOUT, |app| {
                        {
                            let mut io = app
                                .drive_on(GUARD, conn.connect(addr))?
                                .ok()
                                .expect("gated connection");
                            let peer = listener
                                .accept_for(GUARD)
                                .expect("accept")
                                .expect("connected peer");
                            peer.set_nodelay(true).expect("nodelay");
                            peer.read_wait(Some(GUARD)).expect("read timeout");
                            peer.write_wait(Some(GUARD)).expect("write timeout");
                            peer.write_all(b"H").expect("handshake");
                            fibers::TEST
                                .try_wait(app, &probe.established, 1)
                                .expect("received handshake");
                            assert!(app.drive_on(GUARD, io.write_all(b"ping"))?.is_ok());
                            let mut request = [0; 4];
                            peer.read_exact(&mut request).expect("request");
                            assert_eq!(request, *b"ping");

                            if case == 1 {
                                peer.nonblock(true);
                                let mut sent = 0;
                                let mut got = Vec::with_capacity(response.len());
                                while got.len() < response.len() {
                                    if got.len() == sent {
                                        sent += fibers::TEST
                                            .try_run(
                                                app,
                                                PollFn::new(|context| {
                                                    match peer.write(&response[sent..]) {
                                                        Ok(0) => {
                                                            Poll::Ready(Err(peer::Error::WriteZero))
                                                        }
                                                        Err(peer::Error::Syscall(error))
                                                            if error.is_block()
                                                                || error.is_intr() =>
                                                        {
                                                            context.wake();
                                                            Poll::Pending
                                                        }
                                                        result => Poll::Ready(result),
                                                    }
                                                }),
                                            )
                                            .expect("peer write progress")
                                            .expect("reply prefix");
                                        if sent == response.len() {
                                            peer.shutdown(Shutdown::Write).expect("reply EOF");
                                        }
                                    }
                                    if got.is_empty() {
                                        fibers::TEST
                                            .try_wait(app, &probe.retained, 1)
                                            .expect("retained input");
                                    }
                                    let mut lease = app
                                        .drive_on(GUARD, io.read())?
                                        .ok()
                                        .expect("credited read")
                                        .expect("credited input");
                                    let prior = got.len();
                                    lease
                                        .try_copy_to(&mut got, usize::MAX)
                                        .expect("consume input");
                                    drop(lease);
                                    assert!(got.len() > prior, "deferred data remains");
                                }
                                assert_eq!(got, response);
                            } else {
                                peer.write_all(response).expect("reply");
                                drop(peer);
                                if case == 0 {
                                    let mut got = Vec::new();
                                    while let Some(mut lease) =
                                        app.drive_on(GUARD, io.read())?.ok().expect("reply")
                                    {
                                        lease
                                            .try_copy_to(&mut got, usize::MAX)
                                            .expect("consume reply");
                                    }
                                    assert_eq!(got, response);
                                } else if case == 2 {
                                    fibers::TEST
                                        .try_wait(app, &probe.retained, 1)
                                        .expect("retained input");
                                } else {
                                    {
                                        let lease = app
                                            .drive_on(GUARD, io.read())?
                                            .ok()
                                            .expect("close-credit read")
                                            .expect("close-credit lease");
                                        assert_eq!(lease.remaining(), response.len());
                                        assert_eq!(
                                            probe.retired.hits(),
                                            0,
                                            "live lease retains its connection generation",
                                        );
                                    }
                                    for gate in [&probe.eof, &probe.retired] {
                                        fibers::TEST.try_wait(app, gate, 1).expect("retirement");
                                    }
                                }
                            }
                        }
                        if case == 2 {
                            fibers::TEST
                                .try_wait(app, &probe.retired, 1)
                                .expect("unread cursor retirement");
                        }
                        if case != 0 {
                            assert!(probe.released.get() > 0, "retained cursor returns credit");
                        }
                        Ok::<(), drive::Error>(())
                    })
                    .expect("gated application teardown")
                    .expect("gated application drive");
            },
            |result| result.expect("gated executor"),
        );
        assert!(
            reports
                .events()
                .expect("reclamation observations")
                .is_empty(),
            "unexpected reclaimed operations in case {case}: {reports:?}",
        );
    }
}
