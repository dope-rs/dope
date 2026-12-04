use dope::core::{
    driver::{settings::claim::Needs, storage},
    executor::{Build as _, session::Session, task::Task},
};
use dope::manifold::client::attempt::queue::mailbox::Error;
use dope::manifold::network::conn::pool::change::opening::Failure;
use dope_test::harness::scenario;

pub mod common;

use std::net::SocketAddr;

use dope::{
    core::driver::route::{Id, table::conn::Capacity},
    core::executor::drive,
    manifold::{app::Host, timing::Balanced},
    net::tcp::Tcp,
};
use dope_fiber::net::client::{ConnectError, Plan};
use dope_test::reclaim::Reports;
use o3::depot::arena::slab::Vacancy;

use crate::common::network::rounds::client::fault::open::*;

#[test]
fn returns_owned_error() {
    let addr = SocketAddr::from(([127, 0, 0, 1], 9));

    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let runtime = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("runtime configuration");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

    ().run(
        runtime,
        storage::Value::new(plan),
        (),
        &mut reports,
        |(), loan, sess| {
            let plan = loan.pinned().get_ref();
            let store = plan
                .try_build(sess.driver().storage())
                .expect("client port storage");
            {
                let port = store
                    .machine(sess.driver())
                    .expect("the open-failure connector must build from its storage");
                let handle = store.handle();

                let app = Host::new(port);
                (((Session::run_for(sess, app, scenario::TIMEOUT, |app| {
                    let outcome = app.drive(handle.connect(addr))?;
                    let error = outcome.err().expect("wire open must fail");
                    assert!(matches!(
                        error,
                        ConnectError::Open(Failure::Wire(error))
                            if error.cause().0 == "permanent fiber wire open failure"
                    ));
                    Ok::<(), drive::Error>(())
                }))
                .expect("the owned-open-error application must tear down cleanly"))
                .expect("owned-open-error fiber stalled"));
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports
            .events()
            .expect("reclamation observations")
            .is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}

#[test]
fn keeps_unread_error() {
    let addr = SocketAddr::from(([127, 0, 0, 1], 9));

    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let runtime = Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("runtime configuration");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

    ().run(
        runtime,
        storage::Value::new(plan),
        (),
        &mut reports,
        |(), loan, sess| {
            let plan = loan.pinned().get_ref();
            let store = plan
                .try_build(sess.driver().storage())
                .expect("client port storage");
            'machine: {
                let port = store
                    .machine(sess.driver())
                    .expect("the open-failure connector must build from its storage");
                let handle = store.handle();
                let app = Host::new(port);

                let exchange = (Session::run_for(sess, app, scenario::TIMEOUT, |app| {
                    app.drive(Reuse {
                        first: Task::new(handle.connect(addr)),
                        second: Task::new(handle.connect(addr)),
                        phase: Phase::Start,
                    })
                }))
                .ok()
                .expect("the unread-error application must tear down cleanly");
                let (first, second) = exchange
                    .expect("unread-error fiber stalled")
                    .ok()
                    .expect("exact open outcomes");

                let first = match first {
                    ConnectError::Open(Failure::Wire(first)) => first,
                    other => {
                        assert!(
                            matches!(other, ConnectError::Open(Failure::Wire(_))),
                            "the original typed open failure must survive until its first poll"
                        );
                        break 'machine;
                    }
                };
                assert_eq!(first.cause().0, "permanent fiber wire open failure");
                assert!(matches!(
                    second,
                    ConnectError::Mailbox(Error::Queue(Vacancy::Full))
                ));
            }
        },
        |native| native.expect("native lifecycle"),
    );
    assert!(
        reports
            .events()
            .expect("reclamation observations")
            .is_empty(),
        "unexpected reclaimed operations: {reports:?}"
    );
}
