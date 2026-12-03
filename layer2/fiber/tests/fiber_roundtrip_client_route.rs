use std::{pin::Pin, rc::Rc, time::Duration};

use dope::{
    core::{
        dope_sys::{io::reactor::event::Report, table::token::host},
        driver::{
            retained::flight::Arena,
            route::{App as _, Id, KeyTag, table::conn::Capacity},
            settings::{claim::Needs, errors::Claim},
            storage::Value,
        },
        executor::{
            self, Build as _, drive,
            session::{self, Session},
            task::Task,
        },
        io::fd::outbound,
    },
    manifold::{
        app::creation::Error,
        client::conn,
        network::wire::{Identity, Spec, domain::Local, failure},
        timing::Balanced,
    },
    net::tcp::Tcp,
};
use dope_fiber::net::{Io, client::Plan};
use dope_test::{
    fibers,
    harness::{
        peer::{self, AcceptScript},
        scenario,
    },
    reclaim::Reports,
};
use o3::depot::capacity::Count;

pub mod common;
use common::network::rounds::{
    CopyTo as _,
    client::{
        Exchange, MAX_CONN,
        gated::{Probe, Wire},
    },
};

fn try_reply(
    peer: &mut peer::TcpAcceptor<'_>,
    reply: &[u8],
    tries: usize,
) -> Result<(), peer::Error> {
    for _ in 0..tries {
        let stream = peer.accept()?;
        stream.read_wait(Some(Duration::from_secs(2)))?;
        let mut req = [0u8; 64];
        if matches!(stream.read(&mut req), Ok(n) if n > 0) {
            return stream.write_all(reply);
        }
    }
    Ok(())
}

fn try_ping<'d, D: executor::raw::App<'d>, W>(
    app: &mut session::App<
        '_,
        '_,
        'd,
        D,
        impl Report<Event = <Arena as host::raw::Drain>::Reported>,
    >,
    mut io: Io<'_, 'd, 'd, W, conn::Id<'d, KeyTag<0>>>,
) -> Result<Result<Vec<u8>, Exchange<'d, W>>, drive::Error>
where
    W: Spec<TerminalFailure = failure::Never> + 'd,
{
    let sent = app.drive(io.write_all(b"ping"))?;
    if let Err(error) = sent {
        return Ok(Err(Exchange::Write(error)));
    }
    let mut got = Vec::new();
    loop {
        let received = app.drive(io.read())?;
        match received {
            Ok(Some(mut lease)) => {
                if let Err(error) = lease.try_copy_to(&mut got, usize::MAX) {
                    return Ok(Err(Exchange::Consume(error)));
                }
            }
            Ok(None) => break,
            Err(error) => return Ok(Err(Exchange::Read(error))),
        }
    }
    Ok(Ok(got))
}

#[test]
fn owns_outbound_slots() {
    const CONNECTIONS: usize = 1025;

    let port = Plan::<Tcp, Identity>::new(Capacity::fixed::<CONNECTIONS>(), Identity);
    let config = (Needs::from_tree(&port).and_then(|needs| needs.resolve::<Balanced>()))
        .expect("outbound slot configuration must resolve");

    assert!((config.file_slots().accept().count()) == (Count::new(0)));
    assert_eq!(config.file_slots().outbound().count().get(), CONNECTIONS);
}

#[test]
fn rejects_duplicate_route() {
    let first = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let second = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    let refs = (&first, &second);
    let result = Needs::from_tree(&refs).and_then(|needs| needs.resolve::<Balanced>());
    assert!(matches!(result,
        Err(Claim::DuplicateRoute(id)) if id == KeyTag::<0>::ID
    ));
}

#[test]
fn roundtrip() {
    let reply: &[u8] = b"PONG-fiber-connector-roundtrip";
    AcceptScript::with(
        |peer| try_reply(peer, reply, 1),
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<MAX_CONN>(), Identity);
            let runtime = Needs::from_tree(&plan)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

            ().run(
                runtime,
                Value::new(plan),
                (),
                &mut reports,
                |(), loan, core| {
                    let store = loan
                        .pinned()
                        .get_ref()
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver())
                            .expect("the connector route must bind once");
                        let second = store.machine(core.driver());
                        assert!(matches!(
                            second,
                            Err(Error::Descriptor(outbound::Error::Occupied))
                        ));
                        let conn = store.handle();
                        let driven = Session::run_for(core, port, scenario::TIMEOUT, |app| {
                            let opened = app.drive(conn.connect(addr))?;
                            let io = opened
                                .ok()
                                .expect("the roundtrip connector must open its connection");
                            try_ping(app, io).map(|result| {
                                assert_eq!(result.ok().expect("complete ping roundtrip"), reply)
                            })
                        })
                        .expect("the connector roundtrip application must tear down cleanly");
                        driven.expect("roundtrip fiber stalled");
                    }
                    server
                        .finish()
                        .expect("the roundtrip reply-server thread must join")
                        .expect("the roundtrip reply server must complete its accept");
                },
                |native| native.expect("driver lifecycle"),
            );
            assert!(
                reports
                    .events()
                    .expect("reclamation observations")
                    .is_empty(),
                "unexpected reclaimed operations: {reports:?}"
            );
        },
    )
    .expect("reply server");
}

#[test]
fn reuses_cancelled_slot() {
    let reply: &[u8] = b"PONG-after-cancel";
    AcceptScript::with(
        |peer| try_reply(peer, reply, 2),
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
            let runtime = Needs::from_tree(&plan)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

            ().run(
                runtime,
                Value::new(plan),
                (),
                &mut reports,
                |(), loan, core| {
                    let store = loan
                        .pinned()
                        .get_ref()
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver())
                            .expect("the cancelled-slot connector must build from its storage");
                        let conn = store.handle();

                        let driven = Session::run_for(core, port, scenario::TIMEOUT, |app| {
                            let output = app.drive(fibers::TEST.poll_once(conn.connect(addr)))?;
                            assert!(output.is_none());
                            let opened = app.drive(conn.connect(addr))?;
                            let io = opened
                                .ok()
                                .expect("the second connection must open after cancellation");
                            try_ping(app, io).map(|result| {
                                assert_eq!(result.ok().expect("complete ping roundtrip"), reply)
                            })
                        })
                        .expect("the cancelled-slot application must tear down cleanly");
                        driven.expect("cancel roundtrip fiber stalled");
                    }
                    server
                        .finish()
                        .expect("the reply-server thread must join")
                        .expect("the reply server must complete both accepts");
                },
                |native| native.expect("driver lifecycle"),
            );
            assert!(
                reports
                    .events()
                    .expect("reclamation observations")
                    .is_empty(),
                "unexpected reclaimed operations: {reports:?}"
            );
        },
    )
    .expect("reply server");
}

#[test]
fn reuses_settled_slot() {
    const RESPONSE: &[u8] = b"PONG-after-settled-cancel";

    AcceptScript::with(
        |peer| -> Result<(), peer::Error> {
            let old = peer.accept()?;
            old.read_wait(Some(Duration::from_secs(2)))?;
            old.write_all(b"H")?;
            let mut byte = [0; 1];
            assert_eq!(
                old.read(&mut byte)?,
                0,
                "settled cancellation must actively close the unclaimed socket"
            );

            let new = peer.accept()?;
            new.write_all(b"H")?;
            let mut req = [0; 4];
            new.read_exact(&mut req)?;
            assert_eq!(&req, b"ping");
            new.write_all(RESPONSE)
        },
        |server| {
            let addr = server.addr();

            let probe = Rc::new(Probe::default());
            let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
            let runtime = Needs::from_tree(&plan)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

            ().run(
                runtime,
                Value::new(plan),
                (),
                &mut reports,
                |(), loan, core| {
                    let plan = loan.pinned().get_ref();
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine_in(Local::new(Rc::clone(&probe)), core.driver())
                            .expect("the settled-cancel connector must build from its storage");
                        let handle = store.handle();

                        let driven = Session::run_for(core, port, scenario::TIMEOUT, |app| {
                            {
                                let mut old = Task::new(handle.connect(addr));
                                let first =
                                    app.drive(fibers::TEST.poll_once(Pin::new(&mut old)))?;
                                assert!(first.is_none(), "connect must own a pending ticket");

                                fibers::TEST
                                    .try_wait(app, &probe.established, 1)
                                    .expect("bounded progress");
                            }
                            fibers::TEST
                                .try_wait(app, &probe.retired, 1)
                                .expect("bounded progress");

                            let opened = app.drive(handle.connect(addr))?;
                            let next = (opened)
                                .ok()
                                .expect("the replacement connection must open after retirement");
                            try_ping(app, next).map(|result| {
                                assert_eq!(result.ok().expect("complete ping roundtrip"), RESPONSE)
                            })
                        })
                        .expect("the settled-cancel application must tear down cleanly");
                        driven.expect("settled cancel fiber stalled");
                    }
                    server
                        .finish()
                        .expect("the settled-cancel reply-server thread must join")
                        .expect("the settled-cancel reply server must complete both accepts");
                },
                |result| result.expect("driver lifecycle"),
            );
            assert!(
                reports
                    .events()
                    .expect("reclamation observations")
                    .is_empty(),
                "unexpected reclaimed operations: {reports:?}"
            );
        },
    )
    .expect("the settled-cancel reply-server thread must start");
}
