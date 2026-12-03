use std::{net::Shutdown, time::Duration};

use dope::{
    core::{
        driver::{
            route::{Id, table::conn::Capacity},
            settings::claim::Needs,
            storage::Value,
        },
        executor::{Build as _, drive, session::Session},
    },
    manifold::{network::wire::Identity, timing::Balanced},
    net::tcp::Tcp,
};
use dope_fiber::net::client::Plan;
use dope_test::{
    fibers,
    harness::{peer::TcpScript, scenario},
    reclaim::Reports,
};

pub mod common;
use common::network::rounds::{CopyTo as _, client::MAX_CONN};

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
                            .expect("connector machine must be constructed");
                        let conn = store.handle();

                        let driven = Session::run_for(core, port, scenario::TIMEOUT, |app| {
                            let opened = app.drive(conn.connect(addr))?;
                            let mut io = opened.ok().expect("client connection must succeed");
                            let sent = app.drive(dope_fiber::fiber!('_ => async move {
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
                    let port = store.machine(core.driver())
                        .expect("connector machine must be constructed");
                    let conn = store.handle();

                    let driven = Session::run_for(core, port, scenario::TIMEOUT, |app| {
                        let opened = app.drive(conn.connect(addr))?;
                        let mut io = opened.ok().expect("client connection must succeed");
                        app.drive(dope_fiber::fiber!('_ => async move {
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
            },
            |native| native.expect("driver lifecycle"),
        );
        assert!(
            reports.events().expect("reclamation observations").is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    }).expect("half-close server must start");
}
