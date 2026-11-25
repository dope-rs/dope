use dope::manifold::network::wire::domain::Local;
use dope::runtime::executor::session::Completion;
use dope_test::harness::{
    peer::{self, AcceptScript},
    scenario,
};

use crate::common::runtime;
pub mod common;

use std::{pin::Pin, rc::Rc, time::Duration};

use dope::{
    core::driver::route::{Id, table::conn::Capacity},
    manifold::{app::Host, timing::Balanced},
    net::tcp::Tcp,
};
use dope_fiber::{BlockOn as _, abi::Task, net::client::Plan};
use dope_test::{fibers, reclaim::Reports};

use crate::common::network::rounds::client::{
    gated::{Probe, Wire},
    try_ping,
};

#[test]
fn reuses_settled_slot() {
    let mut finish = Completion::new();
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
                            .machine_in(Local::new(Rc::clone(&probe)), &mut sess.driver())
                            .expect("the settled-cancel connector must build from its storage");
                        let handle = store.handle();
                        let app = Host::new(port);

                        let driven =
                            (sess.with_quiesce(&mut finish, app, scenario::TIMEOUT, |mut app| {
                                {
                                    let mut old = Task::new(handle.connect(addr));
                                    let first =
                                        app.block_on(fibers::TEST.poll_once(Pin::new(&mut old)))?;
                                    assert!(first.is_none(), "connect must own a pending ticket");

                                    assert_eq!(
                                        fibers::TEST
                                            .try_wait(&mut app, &probe.established, 1)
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

                                let opened = app.block_on(handle.connect(addr))?;
                                let next = (opened).ok().expect(
                                    "the replacement connection must open after retirement",
                                );
                                try_ping(&mut app, next).map(|result| {
                                    assert_eq!(
                                        result.ok().expect("complete ping roundtrip"),
                                        RESPONSE
                                    )
                                })
                            }))
                            .expect("the settled-cancel application must tear down cleanly");
                        ((driven).expect("settled cancel fiber stalled"));
                    }
                    server
                        .finish()
                        .expect("the settled-cancel reply-server thread must join")
                        .expect("the settled-cancel reply server must complete both accepts");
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
    .expect("the settled-cancel reply-server thread must start");
}
