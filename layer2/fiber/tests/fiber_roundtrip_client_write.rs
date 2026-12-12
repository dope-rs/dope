use std::{net::Shutdown, time::Duration};

use dope::{
    core::{
        driver::route::table::conn::Capacity,
        executor::{drive, session::PROPAGATE},
    },
    manifold::network::wire::Identity,
    net::tcp::Tcp,
};
use dope_fiber::net::client::Plan;
use dope_test::{
    fibers,
    harness::{peer::TcpScript, scenario},
};

pub mod common;
use common::First;
use common::network::rounds::{
    CopyTo as _,
    client::{MAX_CONN, Runtime},
};

#[test]
fn keeps_following_writes() {
    const DELIVERED: &[u8] = b"keptoldnew";
    TcpScript::with(
        |stream| {
            stream
                .read_wait(Some(Duration::from_secs(2)))
                .expect("server read timeout must be configured");
            let mut req = [0; DELIVERED.len()];
            stream
                .read_exact(&mut req)
                .expect("server must receive every client write");
            assert_eq!(&req, DELIVERED);
        },
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<MAX_CONN>(), Identity);
            let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
            executor
                .try_run(&mut reports, move |core, _: &mut (), seed| {
                    let store = plan
                        .try_build(core.driver().storage())
                        .expect("client port storage");
                    {
                        let port = store
                            .machine(core.driver(), First::key(seed))
                            .expect("connector machine must be constructed");
                        let driven = PROPAGATE
                            .run(core, port, scenario::TIMEOUT, |app| {
                                let opened = app.drive((), store.connect(addr))?;
                                let mut io = opened.ok().expect("client connection must succeed");
                                let sent = app.drive((), dope_fiber::fiber!('_ => async move {
                            let output = fibers::TEST.poll_once(io.write_all(b"discarded")).await;
                            assert!(output.is_none());
                            io.write_all(b"kept").await?;
                            io.write_all(b"old").await?;
                            io.write_all(b"new").await
                        }))?;
                                assert!(sent.is_ok(), "following writes must succeed");
                                Ok::<(), drive::Error>(())
                            })
                            .expect("write test application must finish");
                        driven.expect("write fiber stalled");
                    }
                    server.finish().expect("write server must finish");
                })
                .expect("driver lifecycle");
            reports.assert_empty();
        },
    )
    .expect("write server must start");
}

#[test]
fn writes_after_receive_eof() {
    TcpScript::with(|stream| {
            stream
                .write_all(b"tail")
                .expect("server tail must be written");
            stream
                .shutdown(Shutdown::Write)
                .expect("server receive direction must remain open");
            let mut response = [0; 11];
            stream
                .read_exact(&mut response)
                .expect("server must receive writes after EOF");
            assert_eq!(&response, b"firstsecond");
        }, |server| {
        let addr = server.addr();

        let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<MAX_CONN>(), Identity);
        let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
        executor
            .try_run(&mut reports, move |core, _: &mut (), seed| {
                let store = plan
                    .try_build(core.driver().storage())
                    .expect("client port storage");
                {
                    let port = store.machine(core.driver(), First::key(seed))
                        .expect("connector machine must be constructed");
                    let driven = PROPAGATE.run(core, port, scenario::TIMEOUT, |app| {
                        let opened = app.drive((), store.connect(addr))?;
                        let mut io = opened.ok().expect("client connection must succeed");
                        app.drive((), dope_fiber::fiber!('_ => async move {
                            let mut tail = Vec::new();
                            while let Some(mut chunk) = io.read().await.ok().expect("receive must succeed") {
                                chunk.try_copy_to(&mut tail, usize::MAX).expect("consume tail");
                            }
                            assert_eq!(tail, b"tail");
                            assert!(matches!(io.read().await, Ok(None)));
                            io.write_all(b"first").await.ok().expect("first write after EOF");
                            io.write_all(b"second").await.ok().expect("second write after EOF");
                        }))
                    })
                    .expect("half-close application must finish");
                    driven.expect("half-close fiber stalled");
                }
                server.finish().expect("half-close server must finish");
            })
            .expect("driver lifecycle");
        reports.assert_empty();
    }).expect("half-close server must start");
}
