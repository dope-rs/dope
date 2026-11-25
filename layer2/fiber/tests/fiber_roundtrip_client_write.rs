use dope::{ runtime::executor::session::Completion};
use dope_test::harness::{peer::TcpScript, scenario};

use crate::common::runtime;
pub mod common;

use std::{net::Shutdown, time::Duration};

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::app::Host;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::Identity;
use dope::runtime::executor::drive;
use dope_fiber::{BlockOn as _, net::client::Plan};
use dope_test::{fibers, reclaim::Reports};

use crate::common::network::rounds::client::{MAX_CONN, try_into_vec};

#[test]
fn keeps_following_writes() {
    let mut finish = Completion::new();
    const DELIVERED: &[u8] = b"keptoldnew";
    TcpScript::with(|stream| {
            stream
                .read_wait(Some(Duration::from_secs(2)))
                .expect("server read timeout must be configured");
            let mut req = [0; DELIVERED.len()];
            stream
                .read_exact(&mut req)
                .expect("server must receive every client write");
            assert_eq!(&req, DELIVERED);
        }, |server| {
        let addr = server.addr();

        let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<MAX_CONN>(), Identity);
        let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>()).expect("runtime configuration");
        let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

        dope_test::scope::Driver::new(runtime).run(
            dope::core::driver::storage::Value::new(plan),
            dope_test::scope::Run::new(|loan, mut sess| {
                let plan = loan.pinned().get_ref();
                let store = (plan.try_build(sess.driver().storage)).expect("client port storage");
                {
                    let port = store.machine(
                        &mut sess.driver(),
                    ).expect("connector machine must be constructed");
                    let conn = store.handle();
                    let app = Host::new(port);

                    let driven = (sess.with_quiesce(
                        &mut finish,
                        app,
                        scenario::TIMEOUT,
                        |mut app| -> Result<(), drive::Error> {
                            let opened = app.block_on(dope_fiber::fiber!('_ => async move {
                                conn.connect(addr).await
                            }))?;
                            let mut io = opened.ok().expect("client connection must succeed");
                            let sent = app.block_on(dope_fiber::fiber!('_ => async move {
                                let output = fibers::TEST.poll_once(io.write_all(b"discarded")).await;
                                assert!(output.is_none());
                                io.write_all(b"kept").await?;
                                io.write_all(b"old").await?;
                                io.write_all(b"new").await
                            }))?;
                            assert!(sent.is_ok(), "following writes must succeed");
                            Ok(())
                        },
                    ))
                    .expect("write test application must finish");
                    ((driven).expect("write fiber stalled"));
                }
                server.finish().expect("write server must finish");
            }),
            |event| reports.push(event),
            runtime::check_scope,
        );
        assert!(
            reports.events().expect("reclamation observations").is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    }).expect("write server must start");
}

#[test]
fn writes_after_receive_eof() {
    let mut finish = Completion::new();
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
        let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan).and_then(|needs| needs.resolve::<Balanced>()).expect("runtime configuration");
        let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

        dope_test::scope::Driver::new(runtime).run(
            dope::core::driver::storage::Value::new(plan),
            dope_test::scope::Run::new(|loan, mut sess| {
                let plan = loan.pinned().get_ref();
                let store = (plan.try_build(sess.driver().storage)).expect("client port storage");
                {
                    let port = store.machine(
                        &mut sess.driver(),
                    ).expect("connector machine must be constructed");
                    let conn = store.handle();
                    let app = Host::new(port);

                    let driven =
                        (sess.with_quiesce(&mut finish, app, scenario::TIMEOUT, |mut app| -> Result<(), drive::Error> {
                            let opened = app.block_on(dope_fiber::fiber!('_ => async move {
                                conn.connect(addr).await
                            }))?;
                            let mut io = opened.ok().expect("client connection must succeed");
                            app.block_on(dope_fiber::fiber!('_ => async move {
                                let mut tail = Vec::new();
                                while let Some(chunk) = io.read().await.ok().expect("receive must succeed") {
                                    tail.extend_from_slice(&try_into_vec(chunk).expect("consume tail"));
                                }
                                assert_eq!(tail, b"tail");
                                assert!(matches!(io.read().await, Ok(None)));
                                io.write_all(b"first").await.ok().expect("first write after EOF");
                                io.write_all(b"second").await.ok().expect("second write after EOF");
                            }))
                        }))
                        .expect("half-close application must finish");
                    ((driven).expect("half-close fiber stalled"));
                }
                server.finish().expect("half-close server must finish");
            }),
            |event| reports.push(event),
            runtime::check_scope,
        );
        assert!(
            reports.events().expect("reclamation observations").is_empty(),
            "unexpected reclaimed operations: {reports:?}"
        );
    }).expect("half-close server must start");
}
