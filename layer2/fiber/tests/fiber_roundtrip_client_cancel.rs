use dope::{ runtime::executor::session::Completion};
use dope_test::harness::{peer::AcceptScript, scenario};

use crate::common::runtime;
pub mod common;

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::app::Host;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::Identity;
use dope_fiber::{BlockOn as _, net::client::Plan};
use dope_test::{fibers, reclaim::Reports};

use crate::common::network::rounds::client::{try_ping, try_reply};

#[test]
fn reuses_cancelled_slot() {
    let mut finish = Completion::new();
    let reply: &[u8] = b"PONG-after-cancel";
    AcceptScript::with(
        |peer| try_reply(peer, reply, 2),
        |server| {
            let addr = server.addr();

            let plan = Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
            let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

            dope_test::scope::Driver::new(runtime).run(
                dope::core::driver::storage::Value::new(plan),
                dope_test::scope::Run::new(|loan, mut sess| {
                    let plan = loan.pinned().get_ref();
                    let store =
                        (plan.try_build(sess.driver().storage)).expect("client port storage");
                    {
                        let port = store
                            .machine(&mut sess.driver())
                            .expect("the cancelled-slot connector must build from its storage");
                        let conn = store.handle();

                        let app = Host::new(port);
                        let driven =
                            (sess.with_quiesce(&mut finish, app, scenario::TIMEOUT, |mut app| {
                                app.block_on(dope_fiber::fiber!('_ => async move {
                                    let output = fibers::TEST.poll_once(conn.connect(addr)).await;
                                    assert!(output.is_none());
                                }))?;
                                let opened = app.block_on(dope_fiber::fiber!('_ => async move {
                                    conn.connect(addr).await
                                }))?;
                                let io = (opened)
                                    .ok()
                                    .expect("the second connection must open after cancellation");
                                try_ping(&mut app, io).map(|result| {
                                    assert_eq!(result.ok().expect("complete ping roundtrip"), reply)
                                })
                            }))
                            .expect("the cancelled-slot application must tear down cleanly");
                        ((driven).expect("cancel roundtrip fiber stalled"));
                    }
                    server
                        .finish()
                        .expect("the reply-server thread must join")
                        .expect("the reply server must complete both accepts");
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
        },
    )
    .expect("reply server");
}
