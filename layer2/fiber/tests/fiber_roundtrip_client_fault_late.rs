use dope::core::executor::{session::PROPAGATE, task::PollFn};
use dope::manifold::network::wire::domain::Local;
use dope_test::fibers::Reach as _;
use dope_test::harness::{
    GUARD,
    peer::{self, TcpAcceptor},
    scenario,
};

pub mod common;
use common::First;

use std::{net::Ipv4Addr, rc::Rc, task::Poll};

use dope::{core::driver::route::table::conn::Capacity, core::executor::drive, net::tcp::Tcp};
use dope_fiber::net::client::Plan;
use dope_test::fibers;

use crate::common::network::rounds::client::{Runtime, fault::late::*};

#[test]
fn reuses_after_late_error() {
    let state = Rc::new(State::new());
    let listener = TcpAcceptor::bind((Ipv4Addr::LOCALHOST, 0).into()).expect("bind");
    let addr = listener.local_addr().expect("address");
    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let Runtime(executor, mut reports) = Runtime::try_new(&plan).expect("client runtime");
    executor
        .try_run(&mut reports, move |core, _: &mut (), seed| {
            let store = plan
                .try_build(core.driver().storage())
                .expect("client port storage");
            {
                let port = store
                    .machine_in(
                        Local::new(Rc::clone(&state)),
                        core.driver(),
                        First::key(seed),
                    )
                    .expect("late-error connector must be constructed");
                let driven = PROPAGATE
                    .run(
                        core,
                        port,
                        scenario::TIMEOUT,
                        |app| -> Result<(), drive::Error> {
                            let io = app
                                .drive((), store.connect(addr))?
                                .ok()
                                .expect("first connection must succeed");
                            let first = listener
                                .accept_for(GUARD)
                                .expect("first accept")
                                .expect("first connection");
                            drop(io);
                            app.reach(&state.retired, 1);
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

                            let opened = app.drive((), store.connect(addr))?;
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
        })
        .expect("driver lifecycle");
    reports.assert_empty();
}
