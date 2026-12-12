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
    error::read::{Edge, Read},
};
use dope_test::harness::{peer::TcpScript, scenario};

pub mod common;
use common::First;
use common::network::rounds::{
    CopyTo as _,
    client::{
        Runtime,
        fault::{Error, read::*},
    },
};

#[test]
fn reports_failure_once() {
    const CAUSE: &str = "domain-borrowed terminal failure";
    for (plain, expected) in [
        (true, Error::Protocol(CAUSE)),
        (false, Error::Truncated(CAUSE)),
    ] {
        TcpScript::with(
            move |peer| {
                if plain {
                    peer.write_all(b"x").expect("plain input");
                } else {
                    peer.shutdown(Shutdown::Both).expect("peer EOF");
                }
            },
            |server| {
                let addr = server.addr();
                let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
                let Runtime(executor, mut reports) =
                    Runtime::try_new(&plan).expect("client runtime");
                executor
                    .try_run(&mut reports, move |core, _: &mut (), seed| {
                        let store = plan
                            .try_build(core.driver().storage())
                            .expect("client port storage");
                        let port = store.machine(core.driver(), First::key(seed)).expect("client connector");
                        PROPAGATE
                            .run(core, port, scenario::TIMEOUT, |app| {
                                let mut io =
                                    app.drive((), store.connect(addr))?.ok().expect("connection");
                                if plain {
                                    let mut lease = app
                                        .drive((), io.read())?
                                        .ok()
                                        .flatten()
                                        .expect("data precedes the terminal failure");
                                    let mut bytes = Vec::new();
                                    lease
                                        .try_copy_to(&mut bytes, usize::MAX)
                                        .expect("consume received bytes");
                                    assert_eq!(bytes, b"x");
                                }
                                assert!(matches!(app.drive((), io.read())?,
                                    Err(Read::Edge(Edge::Wire(error))) if error.causes() == (&expected, None)
                                ));
                                assert!(matches!(app.drive((), io.read())?, Ok(None)));
                                Ok::<(), drive::Error>(())
                            })
                            .expect("application teardown")
                            .expect("read fiber stalled");
                        server.finish().expect("peer completion");
                    })
                    .expect("driver lifecycle");
                reports.assert_empty();
            },
        )
        .expect("reply server");
    }
}
