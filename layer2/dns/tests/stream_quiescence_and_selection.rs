pub mod common;

use common::{
    fixture,
    refresh::{ADDRESSES, Failure, LANES, OUTBOUND},
    stream,
};
use dope::{
    core::driver::life::{
        creation::Attempt,
        domain,
    },
    runtime::executor::{self, Build as _, session::Completion},
};
use dope_dns::config;

#[test]
fn tcp_quiet_selection() {
    let server = stream::Server::new().expect("stream fixture");
    let servers = config::Servers::try_new([server.other, server.address]).expect("server list");
    let mut received = Vec::new();
    let (storage, plan, layout) = fixture::try_prepare::<OUTBOUND, LANES, ADDRESSES>(
        fixture::configure(servers, 2),
        &mut received,
    )
    .expect("DNS resources");
    let mut finish = Completion::new();
    let mut attempt = Attempt::new();
    let generation = ().try_build(&mut attempt, layout).ok().expect("DNS driver");
    let mut teardown = domain::Teardown::default();
    let outcome = executor::try_enter(
        generation,
        &mut teardown,
        storage,
        dope_test::scope::Run::new(|storage, mut session| {
            let owner = plan
                .bind(storage.pinned().get_ref(), &mut session.driver())
                .map_err(Failure::Install)?;
            stream::compose(server, owner, session, &mut finish)
        }),
        |report| fixture::reclaim(report).expect("DNS reclaim"),
    )
    .ok()
    .expect("DNS scope");
    assert!(
        received.is_empty(),
        "unexpected datagram failure: {received:?}"
    );
    outcome.expect("quiet stream lookup");
}
