pub mod common;

use common::{
    fixture,
    refresh::{ADDRESSES, Failure, LANES, OUTBOUND},
    stream,
};
use dope::core::executor::Build as _;
use dope_dns::config;
use dope_test::reclaim::Events;

#[test]
fn tcp_quiet_selection() {
    let (server, addrs) = stream::Server::new().expect("stream fixture");
    let servers = config::Servers::try_new(addrs).expect("server list");
    let mut received = Vec::new();
    let (storage, plan, layout) = fixture::try_prepare::<OUTBOUND, LANES, ADDRESSES>(
        fixture::configure(servers, 2),
        &mut received,
    )
    .expect("DNS resources");
    let mut reports = Events::default();
    let outcome = ().run(
        layout,
        storage,
        plan,
        &mut reports,
        |plan, storage, core| {
            let owner = plan
                .bind(storage.pinned().get_ref(), core.driver())
                .map_err(Failure::Install)?;
            server.run(owner, core)
        },
        |result| result.expect("DNS scope"),
    );
    for report in reports.0 {
        fixture::reclaim(report).expect("DNS reclaim");
    }
    assert!(
        received.is_empty(),
        "unexpected datagram failure: {received:?}"
    );
    outcome.expect("quiet stream lookup");
}
