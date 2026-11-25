use dope::manifold::client::attempt::queue::mailbox::Error;
use dope::manifold::network::connection::pool::change::opening::Failure;
use dope::runtime::executor::session::Completion;
use dope_test::harness::scenario;

use crate::common::runtime;
pub mod common;

use std::net::SocketAddr;

use dope::{
    core::driver::route::{Id, table::conn::Capacity},
    manifold::{app::Host, timing::Balanced},
    net::tcp::Tcp,
    runtime::executor::drive,
};
use dope_fiber::{
    BlockOn as _,
    abi::Task,
    net::client::{ConnectError, Plan},
};
use dope_test::reclaim::Reports;
use o3::depot::arena::slab::Vacancy;

use crate::common::network::rounds::client::fault::open::*;

#[test]
fn returns_owned_error() {
    let mut finish = Completion::new();
    let addr = SocketAddr::from(([127, 0, 0, 1], 9));

    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("runtime configuration");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

    dope_test::scope::Driver::new(runtime).run(
        dope::core::driver::storage::Value::new(plan),
        dope_test::scope::Run::new(|loan, mut sess| {
            let plan = loan.pinned().get_ref();
            let store = plan
                .try_build(sess.driver().storage)
                .expect("client port storage");
            {
                let port = store
                    .machine(&mut sess.driver())
                    .expect("the open-failure connector must build from its storage");
                let handle = store.handle();

                let app = Host::new(port);
                (((sess.with_quiesce(&mut finish, app, scenario::TIMEOUT, |mut app| {
                    let outcome = app.block_on(handle.connect(addr))?;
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
}

#[test]
fn keeps_unread_error() {
    let mut finish = Completion::new();
    let addr = SocketAddr::from(([127, 0, 0, 1], 9));

    let plan = Plan::<Tcp, Wire>::new(Capacity::fixed::<1>(), ());
    let runtime = dope::core::driver::settings::claim::Needs::from_tree(&plan)
        .and_then(|needs| needs.resolve::<Balanced>())
        .expect("runtime configuration");
    let mut reports = Reports::<_>::new(runtime, [Id::fixed::<0>()]);

    dope_test::scope::Driver::new(runtime).run(
        dope::core::driver::storage::Value::new(plan),
        dope_test::scope::Run::new(|loan, mut sess| {
            let plan = loan.pinned().get_ref();
            let store = plan
                .try_build(sess.driver().storage)
                .expect("client port storage");
            'machine: {
                let port = store
                    .machine(&mut sess.driver())
                    .expect("the open-failure connector must build from its storage");
                let handle = store.handle();
                let app = Host::new(port);

                let exchange =
                    (sess.with_quiesce(&mut finish, app, scenario::TIMEOUT, |mut app| {
                        app.block_on(Reuse {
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
}
