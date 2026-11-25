use std::net::SocketAddr;

use dope::manifold::client::attempt::ConnectFault;
use dope::manifold::network::wire::domain::Local;
use dope::runtime::executor::session::Completion;
use dope_fiber::net::client::ConnectError;
use dope_test::harness::scenario;
pub mod common;
use common::{ runtime};

use dope::core::driver::route::Id;
use dope::core::driver::route::table::conn::Capacity;
use dope::manifold::app::Host;
use dope::manifold::timing::Balanced;
use dope::manifold::network::connection::event;
use dope::net::tcp::Tcp;
use dope::manifold::network::wire::Identity;
use dope_fiber::{BlockOn as _, net::client};
use dope_test::reclaim::Reports;

#[test]
fn failed_dial_reuses_slot() {
    let mut finish = Completion::new();
    let setup = dope::core::driver::settings::Config::for_profile::<Balanced>();
    let mut reports = Reports::<_>::new(setup, [Id::fixed::<0>()]);

    dope_test::scope::Driver::new(setup).run(
        dope::core::driver::storage::Value::new(client::Plan::<Tcp, Identity>::new(
            Capacity::fixed::<1>(),
            Identity,
        )),
        dope_test::scope::Run::new(|loan, mut session| {
            let plan = loan.pinned().get_ref();
            let storage = (plan.try_build(session.driver().storage)).expect("client port storage");
            let handle = storage.handle();
            {
                let conn = storage
                    .machine_in(Local::new(Identity), &mut session.driver())
                    .expect("client machine or teardown failed");
                session
                    .with_quiesce(
                        &mut finish,
                        Host::new(conn),
                        scenario::TIMEOUT,
                        |mut app| {
                            for _ in 0..2 {
                                let result = app
                                    .block_on(handle.connect(SocketAddr::from(([127, 0, 0, 1], 0))))
                                    .expect("connect fiber stalled");
                                assert!(
                                    matches!(
                                        result,
                                        Err(ConnectError::Transport(ConnectFault::Transport(
                                            event::ConnectError::Connect(_)
                                        )))
                                    ),
                                    "unsupported target must report the failed connect operation"
                                );
                            }
                        },
                    )
                    .expect("client machine or teardown failed");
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
