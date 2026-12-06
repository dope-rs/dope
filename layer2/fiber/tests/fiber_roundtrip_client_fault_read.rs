use std::net::Shutdown;

use dope::{
    core::{
        driver::route::table::conn::Capacity,
        executor::{drive, session::PROPAGATE},
    },
    net::tcp::Tcp,
};
use dope_fiber::net::{
    client::Plan,
    error::read::{Buffer, Chunks, Local, Read},
};
use dope_test::harness::{peer::TcpScript, scenario};

pub mod common;
use common::network::rounds::{
    CopyTo as _,
    client::{
        Runtime,
        fault::{Error, read::*},
    },
};

#[test]
fn emits_plain_first() {
    TcpScript::with(
        |peer| peer.write_all(b"x").expect("plain input"),
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
            let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
            executor
                .try_run(&mut reports, move |core| {
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver())
                            .expect("the plain-first connector must build from its storage");
                        let conn = store.handle();
                        let driven = PROPAGATE
                            .run_for(core, port, scenario::TIMEOUT, |app| {
                                let opened = app.drive(conn.connect(addr))?;
                                let mut io =
                                    (opened).ok().expect("the plain-first connection must open");
                                {
                                    let read = app.drive(io.read())?;
                                    let mut lease = (read)
                                        .ok()
                                        .expect("the wire must emit its plain bytes before failure")
                                        .expect(
                                            "the wire must emit its plain bytes before failure",
                                        );
                                    let mut bytes = Vec::new();
                                    lease
                                        .try_copy_to(&mut bytes, usize::MAX)
                                        .expect("consume received bytes");
                                    drop(lease);
                                    assert_eq!(bytes, b"x");
                                }
                                {
                                    let read = app.drive(io.read())?;
                                    assert!(matches!(read,
                                        Err(Read::Wire(error))
                                            if matches!(error.causes(), (Error::Protocol(
                                                "domain-borrowed terminal failure"
                                            ), None))
                                    ));
                                }
                                let closed = app.drive(io.read())?;
                                assert!(
                                    matches!(closed, Ok(None)),
                                    "the plain-first failure must be emitted only once"
                                );
                                Ok::<(), drive::Error>(())
                            })
                            .expect("the plain-first application must tear down cleanly");
                        driven.expect("plain-first fiber stalled");
                    }

                    server.finish().expect("plain-input peer completion");
                })
                .expect("driver lifecycle");
            reports.assert_empty();
        },
    )
    .expect("reply server");
}

#[test]
fn keeps_eof_error() {
    TcpScript::with(
        |stream| {
            assert!(
                stream.shutdown(Shutdown::Both).is_ok(),
                "the EOF peer must close both socket directions"
            );
        },
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
            let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
            executor
                .try_run(&mut reports, move |core| {
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver())
                            .expect("the EOF connector must build from its storage");
                        let conn = store.handle();
                        let driven = PROPAGATE
                            .run_for(core, port, scenario::TIMEOUT, |app| {
                                let opened = app.drive(conn.connect(addr))?;
                                let mut io = (opened).ok().expect("the EOF connection must open");
                                {
                                    let read = app.drive(io.read())?;
                                    assert!(matches!(read,
                                        Err(Read::Wire(error))
                                            if matches!(error.causes(), (Error::Truncated(
                                                "domain-borrowed terminal failure"
                                            ), None))
                                    ));
                                }
                                let closed = app.drive(io.read())?;
                                assert!(
                                    matches!(closed, Ok(None)),
                                    "the EOF failure must be emitted only once"
                                );
                                Ok::<(), drive::Error>(())
                            })
                            .expect("the EOF application must tear down cleanly");
                        driven.expect("EOF fiber stalled");
                    }

                    assert!(server.finish().is_ok(), "the EOF peer thread must join");
                })
                .expect("driver lifecycle");
            reports.assert_empty();
        },
    )
    .expect("the EOF peer thread must start");
}

#[test]
fn typed_capacities() {
    let error: Read<()> = Local::BufferedBytesTooLarge {
        actual: Buffer::new(17),
        maximum: Buffer::new(16),
    }
    .into();
    assert!(matches!(
        error,
        Read::BufferedBytesTooLarge { actual, maximum }
            if actual.get() == 17 && maximum.get() == 16
    ));

    let error: Read<()> = Local::ChunkCountTooLarge {
        actual: Chunks::new(5),
        maximum: Chunks::new(4),
    }
    .into();
    assert!(matches!(
        error,
        Read::ChunkCountTooLarge { actual, maximum }
            if actual.get() == 5 && maximum.get() == 4
    ));
}
