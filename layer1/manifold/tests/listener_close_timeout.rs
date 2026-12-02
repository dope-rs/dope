pub mod common;

use common::manifold::listener::finish::close::{script, wire::Wire};
use dope_core::driver::route::KeyTag;
use dope_manifold::{app::env::Bundle, network::listener::conn::deadline::Kind};
use dope_net::tcp::Tcp;
use dope_test::harness::{
    peer::Peer,
    signals::{Gate, Progress as _},
};

#[test]
fn wait_keeps_deadlines() {
    for draining in [false, true] {
        script::deadline(draining, false);
    }
}

#[test]
fn abandoned_queued_output_keeps_deadline() {
    script::deadline(false, true);
}

#[test]
fn shutdown_keeps_deadline() {
    use common::{manifold::listener::defer::Profile, scenario::case::listener::Listener};
    use dope_test::fibers::Wait;

    let entered = Gate::new();
    let release = Gate::new();
    let received = Gate::new();
    let closed = Gate::new();
    let scenario_listener = Listener::<dope_manifold::app::receive::Borrowed>::new::<1>(
        Default::default(),
    )
    .direct(1);
    let (scenario_application, scenario_wire) = (
        script::App {
            payload: None,
            close: closed.clone(),
            chunk: Some(received.clone()),
            timeout: Some(Kind::Send),
            abandon: false,
        },
        Wire::waiting(entered.clone(), release.clone()),
    );
    let scenario_runtime = scenario_listener
        .settings::<KeyTag<0>, Bundle<Tcp, Wire, Profile>>()
        .expect("listener layout");
    let (result, _reports) = {
        let mut scenario_reports = dope_test::reclaim::Reports::new(
    scenario_runtime, [<dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE],
);
        let scenario_result = dope_test::run_with(
            scenario_runtime,
            (),
            (),
            &mut scenario_reports,
            |(), _, session| {
                let scenario_install = scenario_listener
                    .into_install::<KeyTag<0>, Bundle<Tcp, Wire, Profile>, _>(scenario_wire);
                let scenario_hash = dope_runtime::random::HashState::new(
                    session.driver(),
                    dope_manifold::network::listener::Domain::for_listener(
                        <KeyTag<0> as dope_core::driver::route::App>::ID.raw(),
                    ),
                );
                let scenario_watch = dope_manifold::network::listener::Watch::new();
                let scenario_prepared = scenario_install
                    .prepare::<_, _, _>(scenario_hash, session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                let scenario_native = scenario_prepared
                    .build(scenario_application, &scenario_watch, session.driver())
                    .map_err(crate::common::scenario::case::Failure::Install)?;
                session
                    .with_quiesce(
                        scenario_native,
                        std::time::Duration::from_secs(2),
                        |scenario_app| {
                            let case = scenario_app;

                            let peer = Peer::at(case.inspect().local_addr())
                                .try_connect()
                                .expect("connect peer");
                            peer.write_all(b"REQ").expect("write request");
                            assert_eq!(
                                dope_test::fibers::TEST
                                    .try_wait(case, &received, 1)
                                    .expect("receive request"),
                                Wait::Reached,
                            );
                            peer
                        },
                    )
                    .map_err(crate::common::scenario::case::Failure::Application)
            },
        );
        (scenario_result, scenario_reports)
    };
    assert_ne!(entered.hits(), 0, "shutdown reaches the held wire");
    assert_eq!(release.hits(), 0);
    let _peer = result.expect("shutdown keeps send deadline");
    assert_eq!(closed.hits(), 1);
}
