use std::net::SocketAddr;

use dope::core::{
    driver::{
        route::{Id, table::conn::Capacity},
        settings::Config,
        storage,
    },
    executor::{Build as _, session::Session},
};
use dope::manifold::{
    client::attempt::ConnectFault,
    network::{conn::event, wire::Identity},
    timing::Balanced,
};
use dope::net::tcp::Tcp;
use dope_fiber::net::client::{self, ConnectError};
use dope_test::{harness::scenario, reclaim::Reports};

pub mod common;

#[test]
fn failed_dial_reuses_slot() {
    let setup = Config::for_profile::<Balanced>();
    let mut reports = Reports::<_>::new(setup, [Id::fixed::<0>()]);
    ().run(
        setup,
        storage::Value::new(client::Plan::<Tcp, Identity>::new(
            Capacity::fixed::<1>(),
            Identity,
        )),
        (),
        &mut reports,
        |(), loan, core| {
            let plan = loan.pinned().get_ref();
            let storage = plan
                .try_build(core.driver().storage())
                .expect("client port storage");
            let handle = storage.handle();
            let conn = storage.machine(core.driver()).expect("client machine");
            Session::run_for(core, conn, scenario::TIMEOUT, |app| {
                for _ in 0..2 {
                    let result = app
                        .drive(handle.connect(SocketAddr::from(([127, 0, 0, 1], 0))))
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
            })
            .expect("client machine or teardown failed");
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
