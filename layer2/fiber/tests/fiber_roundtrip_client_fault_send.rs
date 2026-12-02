use dope::core::executor::session;
use dope_fiber::net::error::{Write, read::Read};
use dope_test::harness::{peer::TcpScript, scenario};

pub mod common;

use std::net::Shutdown;

use dope::{
    core::driver::{
        life,
        route::{Id, table::conn::Capacity},
        storage,
    },
    core::executor::drive,
    manifold::timing::Balanced,
    net::tcp::Tcp,
};
use dope_fiber::net::client::Plan;
use dope_test::reclaim::Reports;

use crate::common::network::rounds::client::fault::{Error, send::*};

#[test]
fn submits_before_error() {
    let mut finish = session::Completion::new();
    TcpScript::with(
        |stream| {
            stream
                .shutdown(Shutdown::Write)
                .expect("peer EOF must retain its receive direction");
            let mut req = [0u8; 1];
            stream
                .read_exact(&mut req)
                .expect("the send-failure peer must read the submitted byte");
            assert_eq!(&req, b"x");
        },
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
            let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

            life::creation::try_run(
                runtime,
                storage::Value::new(plan),
                (),
                |(), loan, core| {
                    let plan = loan.pinned().get_ref();
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver())
                            .expect("the send-failure connector must build from its storage");
                        let conn = store.handle();
                        let driven = core
                            .with_quiesce(
                                &mut finish,
                                port,
                                scenario::TIMEOUT,
                                |app| -> Result<(), drive::Error> {
                                    let opened = app.drive(conn.connect(addr))?;
                                    let mut io =
                                        opened.ok().expect("the send-failure connection must open");
                                    {
                                        let eof = app.drive(io.read())?;
                                        assert!(matches!(eof, Ok(None)));
                                    }
                                    let write = app.drive(io.write_all(b"x"))?;
                                    assert!(matches!(
                                        write,
                                        Err(Write::ConnectionFailed { payload: None })
                                    ));
                                    {
                                        let read = app.drive(io.read())?;
                                        assert!(matches!(read,
                                            Err(Read::Wire(error))
                                                if matches!(error.causes(), (Error::Protocol(
                                                    "domain-borrowed terminal failure"
                                                ), None))
                                        ));
                                    }
                                    {
                                        let closed = app.drive(io.read())?;
                                        assert!(
                                            matches!(closed, Ok(None)),
                                            "the send failure must be emitted only once"
                                        );
                                    }
                                    let first = app.drive(io.write_all(b"first"))?;
                                    assert!(matches!(first,
                                        Err(Write::ConnectionClosed {
                                            payload: Some(payload)
                                        }) if payload.as_ref() == b"first"
                                    ));
                                    let second = app.drive(io.write_all(b"second"))?;
                                    assert!(matches!(second,
                                        Err(Write::ConnectionClosed {
                                            payload: Some(payload)
                                        }) if payload.as_ref() == b"second"
                                    ));
                                    Ok(())
                                },
                            )
                            .expect("the send-failure application must tear down cleanly");
                        driven.expect("send-failure fiber stalled");
                    }

                    server
                        .finish()
                        .expect("the send-failure peer thread must join");
                },
                &mut reports,
                |result| {
                    result
                        .as_ref()
                        .map_err(life::creation::Error::cause)
                        .expect("driver lifecycle");
                },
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
    .expect("the send-failure peer thread must start");
}
