use dope::core::executor::session::PROPAGATE;
use dope_fiber::net::error::{
    Write,
    read::{Edge, Read},
};
use dope_test::harness::{peer::TcpScript, scenario};

pub mod common;
use common::First;

use std::net::Shutdown;

use dope::{core::driver::route::table::conn::Capacity, core::executor::drive, net::tcp::Tcp};
use dope_fiber::net::client::Plan;

use crate::common::network::rounds::client::{
    Runtime,
    fault::{Error, send::*},
};

#[test]
fn submits_before_error() {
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
            let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
            executor
                .try_run(&mut reports, move |core, _: &mut (), seed| {
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver(), First::key(seed))
                            .expect("the send-failure connector must build from its storage");
                        let driven = PROPAGATE
                            .run(
                                core,
                                port,
                                scenario::TIMEOUT,
                                |app| -> Result<(), drive::Error> {
                                    let opened = app.drive((), store.connect(addr))?;
                                    let mut io =
                                        opened.ok().expect("the send-failure connection must open");
                                    {
                                        let eof = app.drive((), io.read())?;
                                        assert!(matches!(eof, Ok(None)));
                                    }
                                    let write = app.drive((), io.write_all(b"x"))?;
                                    assert!(matches!(
                                        write,
                                        Err(Write::ConnectionFailed { payload: None })
                                    ));
                                    {
                                        let read = app.drive((), io.read())?;
                                        assert!(matches!(read,
                                            Err(Read::Edge(Edge::Wire(error)))
                                                if matches!(error.causes(), (Error::Protocol(
                                                    "domain-borrowed terminal failure"
                                                ), None))
                                        ));
                                    }
                                    {
                                        let closed = app.drive((), io.read())?;
                                        assert!(
                                            matches!(closed, Ok(None)),
                                            "the send failure must be emitted only once"
                                        );
                                    }
                                    let first = app.drive((), io.write_all(b"first"))?;
                                    assert!(matches!(first,
                                        Err(Write::ConnectionClosed {
                                            payload: Some(payload)
                                        }) if payload.as_ref() == b"first"
                                    ));
                                    let second = app.drive((), io.write_all(b"second"))?;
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
                })
                .expect("driver lifecycle");
            reports.assert_empty();
        },
    )
    .expect("the send-failure peer thread must start");
}
