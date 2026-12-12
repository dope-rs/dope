pub mod common;
use dope::core::driver::life::domain;

use std::cell::Cell;

use common::{
    fixture,
    refresh::{ADDRESSES, LANES, OUTBOUND, Resolution, Run, Setup},
    stream,
};
use dope::{
    core::executor::session::{PROPAGATE, Session},
    manifold::service::discover::{self, RefreshAt as _},
};
use dope_dns::{Target, config, lookup::refresh};
use dope_test::{harness::scenario::TIMEOUT, reclaim::Events};

#[test]
fn tcp_quiet_selection() {
    let (server, addrs) = stream::Server::new().expect("stream fixture");
    let servers = config::Servers::try_new(addrs).expect("server list");
    let mut received = Vec::new();
    let (storage, plan, layout) = fixture::prepare::<OUTBOUND, LANES, ADDRESSES>(
        fixture::configure(servers, 2),
        &mut received,
    )
    .expect("stream fixture plan");
    let run = Run::new(false, 1);
    let mut reports = Events::default();
    let outcome = domain::Generation::try_new(layout, &mut Default::default())
        .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
        .try_run(
            storage,
            plan,
            |plan, storage, core, domains, seed| {
                let owner = fixture::bind(
                    plan,
                    storage.pinned().get_ref(),
                    core.driver(),
                    domains,
                    seed,
                )
                .map_err(Setup::Install)?;
                let target = Target::parse("service.example:443").map_err(Setup::Target)?;
                let now = core.driver_ref().clock().now();
                let (result, ()) = PROPAGATE.lend(core, owner, |core, head| {
                    let resolver = head.root_client();
                    let mut session = match Session::admit(core, head, (now.into(), TIMEOUT)) {
                        Ok(session) => session,
                        Err(done) => return (done, ()),
                    };
                    let mut query = match resolver
                        .discovery::<refresh::Transport>(session.driver().state_token(), target)
                    {
                        Ok(query) => query,
                        Err(error) => return (session.reject(error), ()),
                    };
                    query.refresh_at(now, discover::Reason::Startup);
                    let next = Cell::new(Some(now.into()));
                    let app = Resolution {
                        discovery: query,
                        run: &run,
                        next: &next,
                    };
                    let done = session.with_app(app, |app| server.drive(app, now.into(), &run));
                    (done, ())
                });
                Ok::<_, Setup>(result)
            },
            &mut reports,
        )
        .unwrap_or_else(|error| panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause)));
    for report in reports.0 {
        fixture::reclaim(report).expect("DNS reclaim");
    }
    assert!(
        received.is_empty(),
        "unexpected datagram failure: {received:?}"
    );
    outcome
        .expect("stream setup")
        .expect("stream session")
        .expect("quiet stream lookup");
    assert!(
        run.fault.get().is_none(),
        "DNS shutdown fault: {:?}",
        run.fault.get()
    );
}
