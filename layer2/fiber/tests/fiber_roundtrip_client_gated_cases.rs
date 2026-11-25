use dope::core::driver::settings::Receive;
use dope::core::driver::storage::Value;
use dope::manifold::network::wire::domain::Local;
use dope::runtime::executor::session::Completion;
use dope_test::harness::scenario;

use crate::common::runtime;
pub mod common;

use std::{
    net::{Ipv4Addr, Shutdown},
    rc::Rc,
    task::Poll,
};

use dope::{
    core::driver::{
        route::{Id, table::conn::Capacity},
        settings::claim::Needs,
    },
    manifold::{app::Host, timing::Balanced},
    net::tcp::Tcp,
    runtime::executor::drive,
};
use dope_fiber::{BlockOn as _, abi::poll_fn, net::client::Plan};
use dope_test::{
    fibers,
    harness::{
        peer::{self, TcpAcceptor},
        signals::Progress as _,
    },
    reclaim::Reports,
};
use o3::buffer::Source as _;

use crate::common::network::rounds::client::{
    MAX_CONN,
    gated::{Probe, Wire},
    try_into_vec,
};

#[test]
fn parks_until_receive() {
    let mut finish = Completion::new();
    let reply: &[u8] = b"PONG-gated";
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
    let probe = Rc::new(Probe::default());
    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<MAX_CONN>(), ());
    let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("runtime configuration");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

    dope_test::scope::Driver::new(runtime).run(
        dope::core::driver::storage::Value::new(plan),
        dope_test::scope::Run::new(|loan, mut sess| {
            let plan = loan.pinned().get_ref();
            let store = (plan.try_build(sess.driver().storage)).expect("client port storage");
            {
                let link = store
                    .machine_in(Local::new(Rc::clone(&probe)), &mut sess.driver())
                    .expect("gated connector must be constructed");
                let conn = store.handle();

                let app = Host::new(link);
                let driven = (sess.with_quiesce(
                    &mut finish,
                    app,
                    scenario::TIMEOUT,
                    |mut app| -> Result<(), drive::Error> {
                        let opened = app.block_on(conn.connect(addr))?;
                        let mut io = (opened).ok().expect("gated connection must succeed");
                        let peer = probe.start(&mut app, &listener, &mut io);
                        peer.write_all(reply).expect("reply");
                        drop(peer);
                        let mut got = Vec::new();
                        while let Some(lease) = app.block_on(io.read())?.ok().expect("reply") {
                            got.extend_from_slice(&try_into_vec(lease).expect("consume reply"));
                        }
                        assert_eq!(got, reply);
                        Ok(())
                    },
                ))
                .expect("gated test application must finish");
                ((driven).expect("gated roundtrip fiber stalled"));
            }
            assert!(
                probe.attempts.handle().hits() <= 4,
                "wire send path spun {} times before receive",
                probe.attempts.handle().hits(),
            );
        }),
        |event| reports.push(event),
        runtime::check_scope,
    );
    assert!(
        reports
            .events()
            .expect("reclamation observations")
            .is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn credit_resumes_receive() {
    let mut finish = Completion::new();
    static RESPONSE: [u8; 32 * 1024] = [b'R'; 32 * 1024];
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
    let probe = Rc::new(Probe::default());
    let port = Plan::<Tcp, Wire>::new(Capacity::fixed::<MAX_CONN>(), ());
    let cfg = ((Needs::from_tree(&port).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("credited driver configuration must resolve"))
    .with_receive(Receive::fixed::<64, 1024>());
    use dope::core::driver::life::creation::Attempt;
    let mut create = Attempt::new();
    let result = dope::runtime::executor::Build::try_build((), &mut create, cfg);
    result
        .as_ref()
        .map_err(|error| error.kind())
        .expect("credited executor must be constructed");
    let Ok(exec) = result else {
        return;
    };
    let input = Value::new(port);
    let mut reports = Reports::<_>::new(cfg, [Id::fixed::<0>()]);

    {
        let mut teardown = dope::core::driver::life::domain::Teardown::default();
        let result = dope::runtime::executor::enter(
            exec,
            &mut teardown,
            input,
            dope_test::scope::Run::new(|loan, mut sess| {
                let plan = loan.pinned().get_ref();
                let store = (plan.try_build(sess.driver().storage)).expect("client port storage");
                {
                    let link = store
                        .machine_in(Local::new(Rc::clone(&probe)), &mut sess.driver())
                        .expect("credited connector must be constructed");
                    let conn = store.handle();

                    let app = Host::new(link);
                    let driven = (sess.with_quiesce(
                        &mut finish,
                        app,
                        scenario::TIMEOUT,
                        |mut app| -> Result<(), drive::Error> {
                            let opened = app.block_on(conn.connect(addr))?;
                            let io = (opened).ok().expect("credited connection must succeed");
                            let mut io = io;
                            let peer = probe.start(&mut app, &listener, &mut io);
                            peer.nonblock(true);
                            let mut sent = 0;
                            let mut got = Vec::with_capacity(RESPONSE.len());
                            while got.len() < RESPONSE.len() {
                                if got.len() == sent {
                                    sent += fibers::TEST
                                        .try_run(
                                            &mut app,
                                            poll_fn(|context| {
                                                match peer.write(&RESPONSE[sent..]) {
                                                    Ok(0) => {
                                                        Poll::Ready(Err(peer::Error::WriteZero))
                                                    }
                                                    Err(peer::Error::Syscall(error))
                                                        if error.is_block() || error.is_intr() =>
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
                                    if sent == RESPONSE.len() {
                                        peer.shutdown(Shutdown::Write).expect("reply EOF");
                                    }
                                }
                                if got.is_empty() {
                                    assert_eq!(
                                        fibers::TEST
                                            .try_wait(&mut app, &probe.retained, 1)
                                            .expect("bounded progress"),
                                        fibers::Wait::Reached
                                    );
                                }
                                let read = app.block_on(io.read())?;
                                let lease = (read)
                                    .ok()
                                    .expect("credited response must remain open")
                                    .expect("credited response must remain open");
                                let bytes = try_into_vec(lease).expect("consume received bytes");
                                assert!(
                                    !bytes.is_empty(),
                                    "connection closed before deferred data drained"
                                );
                                got.extend_from_slice(&bytes);
                            }
                            assert_eq!(got, RESPONSE);
                            Ok(())
                        },
                    ))
                    .expect("credited test application must finish");
                    ((driven).expect("credited fiber stalled"));

                    assert!(
                        probe.released.get() > 0,
                        "dropping a retained cursor must return its receive credit"
                    );
                }
            }),
            |event| reports.push(event),
        );
        assert!(
            reports
                .events()
                .expect("reclamation observations")
                .is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );

        assert!(result.is_ok(), "credited scenario must finish");
    };
}

#[test]
fn drop_returns_credit() {
    let mut finish = Completion::new();
    static RESPONSE: [u8; 1024] = [b'Q'; 1024];
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
    let probe = Rc::new(Probe::default());
    let port = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let cfg = ((Needs::from_tree(&port).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("drop-credit driver configuration must resolve"))
    .with_receive(Receive::fixed::<8, 1024>());
    use dope::core::driver::life::creation::Attempt;
    let mut create = Attempt::new();
    let result = dope::runtime::executor::Build::try_build((), &mut create, cfg);
    result
        .as_ref()
        .map_err(|error| error.kind())
        .expect("drop-credit executor must be constructed");
    let Ok(exec) = result else {
        return;
    };
    let input = Value::new(port);
    let mut reports = Reports::<_>::new(cfg, [Id::fixed::<0>()]);

    {
        let mut teardown = dope::core::driver::life::domain::Teardown::default();
        let result = dope::runtime::executor::enter(
            exec,
            &mut teardown,
            input,
            dope_test::scope::Run::new(|loan, mut sess| {
                let plan = loan.pinned().get_ref();
                let store = (plan.try_build(sess.driver().storage)).expect("client port storage");
                {
                    let link = store
                        .machine_in(Local::new(Rc::clone(&probe)), &mut sess.driver())
                        .expect("drop-credit connector must be constructed");
                    let conn = store.handle();
                    let app = Host::new(link);

                    let driven = (sess.with_quiesce(
                        &mut finish,
                        app,
                        scenario::TIMEOUT,
                        |mut app| -> Result<(), drive::Error> {
                            {
                                let opened = app.block_on(conn.connect(addr))?;
                                let mut io =
                                    (opened).ok().expect("drop-credit connection must succeed");
                                let peer = probe.start(&mut app, &listener, &mut io);
                                peer.write_all(&RESPONSE).expect("reply");
                                drop(peer);
                                assert_eq!(
                                    fibers::TEST
                                        .try_wait(&mut app, &probe.retained, 1)
                                        .expect("bounded progress"),
                                    fibers::Wait::Reached
                                );
                            }
                            assert_eq!(
                                fibers::TEST
                                    .try_wait(&mut app, &probe.retired, 1)
                                    .expect("bounded progress"),
                                fibers::Wait::Reached
                            );
                            assert!(
                                probe.released.get() > 0,
                                "detaching Io must drop its unread credited cursor"
                            );
                            Ok(())
                        },
                    ))
                    .expect("drop-credit test application must finish");
                    ((driven).expect("drop-credit fiber stalled"));
                }
            }),
            |event| reports.push(event),
        );
        assert!(
            reports
                .events()
                .expect("reclamation observations")
                .is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );

        assert!(result.is_ok(), "drop-credit scenario must finish");
    };
}

#[test]
fn credit_resumes_close() {
    let mut finish = Completion::new();
    static RESPONSE: [u8; 1024] = [b'W'; 1024];
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
    let probe = Rc::new(Probe::default());
    let port = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let cfg = ((Needs::from_tree(&port).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("close-credit driver configuration must resolve"))
    .with_receive(Receive::fixed::<8, 1024>());
    use dope::core::driver::life::creation::Attempt;
    let mut create = Attempt::new();
    let exec = (dope::runtime::executor::Build::try_build((), &mut create, cfg))
        .ok()
        .expect("close-credit executor must be constructed");
    let input = Value::new(port);
    let mut reports = Reports::<_>::new(cfg, [Id::fixed::<0>()]);

    {
        let mut teardown = dope::core::driver::life::domain::Teardown::default();
        let result = dope::runtime::executor::enter(
            exec,
            &mut teardown,
            input,
            dope_test::scope::Run::new(|loan, mut sess| {
                let plan = loan.pinned().get_ref();
                let store = (plan.try_build(sess.driver().storage)).expect("client port storage");
                {
                    let link = store
                        .machine_in(Local::new(Rc::clone(&probe)), &mut sess.driver())
                        .expect("close-credit connector must be constructed");
                    let conn = store.handle();
                    let app = Host::new(link);

                    let driven = (sess.with_quiesce(
                        &mut finish,
                        app,
                        scenario::TIMEOUT,
                        |mut app| -> Result<(), drive::Error> {
                            {
                                let opened = app.block_on(conn.connect(addr))?;
                                let mut io =
                                    (opened).ok().expect("close-credit connection must succeed");
                                let peer = probe.start(&mut app, &listener, &mut io);
                                peer.write_all(&RESPONSE).expect("reply");
                                drop(peer);
                                {
                                    let read = app.block_on(io.read())?;
                                    let lease = (read)
                                        .ok()
                                        .expect("close-credit read must retain a lease")
                                        .expect("close-credit read must retain a lease");

                                    assert_eq!(lease.remaining(), RESPONSE.len());
                                    assert_eq!(
                                        probe.retired.hits(),
                                        0,
                                        "the live lease must retain its exact connection generation"
                                    );
                                }
                                assert_eq!(
                                    fibers::TEST
                                        .try_wait(&mut app, &probe.eof, 1)
                                        .expect("bounded progress"),
                                    fibers::Wait::Reached
                                );
                                assert_eq!(
                                    fibers::TEST
                                        .try_wait(&mut app, &probe.retired, 1)
                                        .expect("bounded progress"),
                                    fibers::Wait::Reached
                                );
                            }
                            assert!(probe.released.get() > 0);
                            Ok(())
                        },
                    ))
                    .expect("close-credit test application must finish");
                    ((driven).expect("close-credit fiber stalled"));
                }
            }),
            |event| reports.push(event),
        );
        assert!(
            reports
                .events()
                .expect("reclamation observations")
                .is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );

        assert!(result.is_ok(), "close-credit scenario must finish");
    };
}
