use dope::core::{
    driver::{settings::claim::Needs, storage},
    executor::{
        Build as _,
        session::Session,
        task::{PollFn, Task, context::Continue},
    },
};
use dope_core::driver::route::KeyTag;
use dope_test::harness::{peer::TcpScript, scenario};

pub mod common;

use std::{array, task::Poll};

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::network::wire::Identity;
use dope::manifold::timing::Balanced;
use dope::net::tcp::Tcp;
use dope_fiber::net::{client::Plan, error::Write};
use dope_test::reclaim::Reports;

use crate::common::network::rounds::client::shutdown::*;

#[test]
fn shutdown_preserves_write() {
    TcpScript::with_many::<4, _>(
        |streams| {
            for stream in streams {
                let mut bytes = Vec::new();
                stream
                    .read_to_end(&mut bytes)
                    .expect("shutdown closes every peer");
                assert!(bytes.is_empty());
            }
        },
        |server| {
            let addr = server.addr();
            let plans = (
                Plan::<Tcp, Identity, KeyTag<0>>::new(Capacity::fixed::<1>(), Identity),
                Plan::<Tcp, Identity, KeyTag<1>>::new(Capacity::fixed::<257>(), Identity),
            );
            let runtime = Needs::from_tree(&plans)
                .and_then(|needs| needs.resolve::<Balanced>())
                .expect("runtime configuration");
            let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>(), Id::fixed::<1>()]);
            ().run(
                runtime,
                storage::Value::new(plans),
                (),
                &mut reports,
                |(), loan, sess| {
                    let plans = loan.pinned().get_ref();
                    let first = plans
                        .0
                        .try_build(sess.driver().storage())
                        .expect("first port");
                    let second = plans
                        .1
                        .try_build(sess.driver().storage())
                        .expect("second port");
                    {
                        let one = first.machine(sess.driver()).expect("first machine");
                        {
                            let two = second.machine(sess.driver()).expect("second machine");
                            let handle1 = first.handle();
                            let handle2 = second.handle();
                            let held = Session::run_for(
                                sess,
                                App {
                                    first: one,
                                    second: two,
                                },
                                scenario::TIMEOUT,
                                |app| {
                                    let first = app
                                        .drive(handle1.connect(addr))
                                        .expect("first connect progresses")
                                        .ok()
                                        .expect("first connects");
                                    let second = array::from_fn::<_, 3, _>(|_| {
                                        app.drive(handle2.connect(addr))
                                            .expect("second connect progresses")
                                            .ok()
                                            .expect("second connects")
                                    });
                                    let writer = dope_fiber::fiber!('_ => async move {
                                        let mut first = first;
                                        first.write_all(PAYLOAD).await
                                    });
                                    let mut writer = Some(Box::pin(Task::new(writer)));
                                    let (writer, poll) = app
                                        .drive(PollFn::admitted(move |admit| {
                                            let Some(mut child) = writer.take() else {
                                                return Poll::Pending;
                                            };
                                            let (poll, context) = admit.poll(child.as_mut());
                                            while let Continue::Permit(_) = context.try_continue() {
                                            }
                                            Poll::Ready((child, poll))
                                        }))
                                        .expect("write is staged");
                                    assert!(poll.is_pending(), "write remains pending");
                                    (writer, second)
                                },
                            );
                            assert!(
                                held.is_ok(),
                                "shutdown completes with both domains retained"
                            );
                            let (mut writer, _second) = held.ok().expect("shutdown");
                            let wrote = Session::run(sess, (), |app| app.drive(writer.as_mut()))
                                .ok()
                                .expect("completed application")
                                .expect("retained write progresses");
                            let payload = match wrote {
                                Err(Write::ConnectionClosed { payload }) => payload,
                                _ => None,
                            }
                            .expect("shutdown preserves the exact write failure");
                            assert_eq!(payload.as_ref(), PAYLOAD);
                        }
                    }
                    server.finish().expect("shutdown peers finish");
                },
                |native| native.expect("native lifecycle"),
            );
            assert!(
                reports
                    .events()
                    .expect("reclamation observations")
                    .is_empty(),
                "unexpected shutdown reclamation: {reports:?}"
            );
        },
    )
    .expect("shutdown peers");
}
