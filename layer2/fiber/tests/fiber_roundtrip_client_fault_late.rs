use dope::core::driver::{settings::claim::Needs, storage::Value};
use dope::core::executor::{Build as _, session::Session, task::PollFn};
use dope::manifold::network::wire::domain::Local;
use dope_test::harness::{
    GUARD,
    peer::{self, TcpAcceptor},
    scenario,
};

pub mod common;

use std::{net::Ipv4Addr, rc::Rc, task::Poll};

use dope::{
    core::driver::route::{Id, table::conn::Capacity},
    core::executor::drive,
    manifold::timing::Balanced,
    net::tcp::Tcp,
};
use dope_fiber::net::client::Plan;
use dope_test::{fibers, reclaim::Reports};

use crate::common::network::rounds::client::fault::late::*;

#[test]
fn reuses_after_late_error() {
    let state = Rc::new(State::new());
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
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
                    .machine_in(Local::new(Rc::clone(&state)), core.driver())
                    .expect("late-error connector must be constructed");
                let conn = store.handle();

                let driven = Session::run_for(
                    core,
                    port,
                    scenario::TIMEOUT,
                    |app| -> Result<(), drive::Error> {
                        let io = app
                            .drive(conn.connect(addr))?
                            .ok()
                            .expect("first connection must succeed");
                        let first = listener
                            .accept_for(GUARD)
                            .expect("first accept")
                            .expect("first connection");
                        drop(io);
                        fibers::TEST
                            .try_wait(app, &state.retired, 1)
                            .expect("bounded progress");
                        first.nonblock(true);
                        assert_eq!(
                            fibers::TEST
                                .try_run(
                                    app,
                                    PollFn::new(|context| match first.read(&mut [0]) {
                                        Err(peer::Error::Syscall(error))
                                            if error.is_block() || error.is_intr() =>
                                        {
                                            context.wake();
                                            Poll::Pending
                                        }
                                        result => Poll::Ready(result),
                                    }),
                                )
                                .expect("first close progress")
                                .expect("first EOF"),
                            0
                        );

                        let opened = app.drive(conn.connect(addr))?;
                        assert!(opened.is_ok(), "reused connection must succeed");
                        let _next = listener
                            .accept_for(GUARD)
                            .expect("second accept")
                            .expect("reused connection");
                        assert!(
                            state.is_done(),
                            "the late close failure was not processed before lane reuse"
                        );
                        Ok(())
                    },
                )
                .expect("late-error test application must finish");
                driven.expect("late-error fiber stalled");
            }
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
}
