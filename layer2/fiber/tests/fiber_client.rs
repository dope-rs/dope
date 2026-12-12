use std::net::SocketAddr;

use dope::core::{
    driver::{
        route::{Id, table::conn::Capacity},
        settings::Config,
    },
    executor::session::PROPAGATE,
};
use dope::manifold::{
    client::attempt::ConnectFault,
    network::{conn::event, wire::Identity},
    timing::Balanced,
};
use dope::net::tcp::Tcp;
use dope_fiber::net::client::{self, ConnectError};
use dope_test::{
    harness::{Executor, scenario},
    reclaim::Reports,
};

pub mod common;
use common::First;

#[test]
fn failed_dial_reuses_slot() {
    let setup = Config::for_profile::<Balanced>();
    let mut reports = Reports::<_>::new(setup, [Id::fixed::<0>()]);
    let plan = client::Plan::<Tcp, Identity>::new(Capacity::fixed::<1>(), Identity);
    Executor((), setup)
        .try_run(&mut reports, |core, _: &mut (), seed| {
            let storage = plan
                .try_build(core.driver().storage())
                .expect("client port storage");
            let conn = storage
                .machine(core.driver(), First::key(seed))
                .expect("client machine");
            PROPAGATE
                .run(core, conn, scenario::TIMEOUT, |app| {
                    for _ in 0..2 {
                        let result = app
                            .drive((), storage.connect(SocketAddr::from(([127, 0, 0, 1], 0))))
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
        })
        .expect("native lifecycle");
    reports.assert_empty();
}
