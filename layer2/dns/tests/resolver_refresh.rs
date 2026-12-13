pub mod common;
use dope::core::driver::{life::domain, schedule::clock};

use std::{cell::Cell, time::Duration};

use dope::{
    core::executor::{
        drive,
        root::Runner as _,
        session::{Install, PROPAGATE},
    },
    manifold::{
        network::datagram::RejectCause,
        service::discover::{self, PollAt as _, RefreshAt as _},
    },
};
use dope_dns::{
    Target, config,
    lookup::{error, refresh::Transport},
};
use dope_test::{
    harness::{observe::VecCellExt as _, scenario::TIMEOUT},
    reclaim::Events,
};

use crate::common::{
    fixture,
    refresh::{
        ADDRESSES, Advance, BOTH, FIRST, Fault, LANES, NEXT, OUTBOUND, Resolution, Run, Setup,
        server::{self, Server, Stub},
    },
    stream,
};

enum Peer<'a> {
    Refresh(Server<'a>, Option<Duration>),
    Stream(stream::Server<'a>),
}

impl Peer<'_> {
    fn resolve(self, config: config::Config, run: &Run) {
        let mut received = Vec::new();
        let (storage, plan, layout) =
            fixture::prepare::<OUTBOUND, LANES, ADDRESSES>(config, &mut received)
                .expect("DNS plan");
        let mut reports = Events::default();
        let outcome = domain::Generation::try_new(layout, &mut Default::default())
            .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
            .try_run(
                storage,
                plan,
                |plan, storage, core, domains, seed| {
                    let owner = fixture::bind(plan, storage, core.driver(), domains, seed)
                        .map_err(Setup::Install)?;
                    let target = Target::parse("service.example:443").map_err(Setup::Target)?;
                    let now = core.driver_ref().clock().now();
                    let (result, ()) = PROPAGATE.lend(core, owner, |core, head| {
                        let resolver = head.root_client();
                        let mut session = match Install::admit(core, head, (now.into(), TIMEOUT)) {
                            Ok(session) => session,
                            Err(done) => return (done, ()),
                        };
                        let mut query = match resolver
                            .discovery::<Transport>(session.driver().state_token(), target)
                        {
                            Ok(query) => query,
                            Err(error) => return (session.reject(error), ()),
                        };
                        query.refresh_at(now, discover::Reason::Startup);
                        let next = Cell::new(Some(now.into()));
                        let app = Resolution {
                            discovery: session.driver().region_token().bind(query),
                            run,
                            next: &next,
                        };
                        let done = session.with_app(app, |app| {
                            let (mut server, mut delay) = match self {
                                Peer::Refresh(server, delay) => (server, delay),
                                Peer::Stream(server) => return server.drive(app, now.into(), run),
                            };
                            let mut now = clock::Deadline::from(now);
                            while run.resolved.len() < run.stop_after {
                                let fixed = app
                                    .run_turns((now, TIMEOUT), run.until(&mut server))
                                    .map_err(Advance::Drive)?;
                                if let Some(error) = run.fault.get() {
                                    return Err(Advance::Observed(error));
                                }
                                if let Some((reply, peer)) = fixed.map_err(Advance::Signal)? {
                                    let delay = delay
                                        .take()
                                        .ok_or(Advance::Signal(server::Failure::Alias))?;
                                    now = now.try_add(delay).map_err(Advance::Clock)?;
                                    server.send(&reply, peer).map_err(Advance::Signal)?;
                                } else if run.resolved.len() < run.stop_after {
                                    let due = next.get().ok_or(Advance::Deadline)?;
                                    if due <= now {
                                        return Err(Advance::Deadline);
                                    }
                                    now = due;
                                }
                            }
                            Ok(())
                        });
                        (done, ())
                    });
                    Ok::<_, Setup>(result)
                },
                &mut reports,
            )
            .unwrap_or_else(|error| {
                panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause))
            });
        fixture::reclaim::<true>(reports).expect("DNS reclaim");
        outcome
            .expect("DNS setup")
            .expect("DNS session")
            .expect("DNS application");
        assert!(received.is_empty(), "unexpected DNS receive: {received:?}");
    }
}

#[test]
fn tcp_quiet_selection() {
    let (server, addrs) = stream::Server::new().expect("stream fixture");
    let servers = config::Servers::try_new(addrs).expect("server list");
    let run = Run::new(false, 1);
    Peer::Stream(server).resolve(fixture::configure(servers, 2), &run);
    assert!(
        run.fault.get().is_none(),
        "DNS shutdown fault: {:?}",
        run.fault.get()
    );
}

#[test]
fn stops_pending_datagram() {
    let servers = config::Servers::try_new([fixture::SERVER]).expect("DNS server");
    let mut config = fixture::configure(servers, 1);
    config.query.attempt_timeout = Duration::from_secs(60);
    config.query.total_timeout = Duration::from_secs(60);
    let run = Run::new(false, 1);
    let mut received = Vec::new();
    let (storage, plan, layout) =
        fixture::prepare::<OUTBOUND, LANES, ADDRESSES>(config, &mut received)
            .expect("datagram fixture plan");
    let mut reports = Events::default();
    domain::Generation::try_new(layout, &mut Default::default())
        .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
        .try_run(
            storage,
            plan,
            |plan, storage, core, domains, seed| {
                let target = Target::parse("pending.example:443").expect("DNS target");
                let owner = fixture::bind(plan, storage, core.driver(), domains, seed)
                    .expect("DNS install");
                let (result, ()) = PROPAGATE.lend(core, owner, |core, head| {
                    let resolver = head.root_client();
                    let mut session = match Install::admit(core, head, TIMEOUT) {
                        Ok(session) => session,
                        Err(done) => return (done, ()),
                    };
                    let now = session.driver().driver_ref().clock().now();
                    let mut query = match resolver
                        .discovery::<Transport>(session.driver().state_token(), target)
                    {
                        Ok(query) => query,
                        Err(error) => return (session.reject(error), ()),
                    };
                    query.refresh_at(now, discover::Reason::Startup);
                    assert!(matches!(
                        query.poll_at(session.driver().state_token(), now, &mut None),
                        discover::Action::Pending { .. }
                    ));
                    let next = Cell::new(Some(now.into()));
                    let app = Resolution {
                        discovery: session.driver().region_token().bind(query),
                        run: &run,
                        next: &next,
                    };
                    let done = session.with_app::<_, _, _, drive::Error>(app, |_| ());
                    (done, ())
                });
                result.expect("pending DNS shutdown");
            },
            &mut reports,
        )
        .unwrap_or_else(|error| panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause)));
    fixture::reclaim::<true>(reports).expect("DNS reclaim");
    assert!(matches!(
        run.fault.get(),
        Some(Fault::Query(error::Error::Query {
            kind: error::Kind::Datagram(error::Datagram::Rejected(RejectCause::Inactive)),
            ..
        }))
    ));
    assert_eq!(run.failures.get(), 1);
    assert!(received.is_empty(), "unexpected DNS receive: {received:?}");
}

#[test]
fn refresh_cases() {
    enum Check {
        Both(bool),
        Retained,
        Renewed,
        Replaced,
        Zero,
        Ttl(bool, u64),
        Recovered,
        Expired,
    }
    for (check, ttls, aliases, delay) in [
        (Check::Both(false), &[30][..], None, None),
        (Check::Both(true), &[30], None, None),
        (Check::Retained, &[30], None, None),
        (Check::Renewed, &[30], None, None),
        (Check::Replaced, &[30], None, None),
        (Check::Zero, &[0], None, None),
        (Check::Ttl(true, 0), &[0x8000_0000], None, None),
        (Check::Ttl(true, 1000), &[30, 1], None, None),
        (Check::Ttl(true, 500), &[30], Some(&[30, 1][..]), Some(500)),
        (Check::Ttl(true, 0), &[30], Some(&[1]), Some(1500)),
        (Check::Ttl(false, 500), &[1], Some(&[30]), Some(500)),
        (Check::Recovered, &[30], None, None),
        (Check::Expired, &[30], None, None),
    ] {
        let (truncate, rotate, dropped, max, stale, limit) = match check {
            Check::Both(truncate) => (truncate, false, 0, 60_000, 60_000, 1),
            Check::Retained | Check::Renewed => (false, true, 0, 200, 200, 3),
            Check::Replaced => (false, true, 0, 200, 200, 2),
            Check::Zero => (false, true, 0, 60_000, 50, 2),
            Check::Ttl(rotate, _) => (false, rotate, 0, 60_000, 50, 1),
            Check::Recovered => (false, true, 2, 20, 100, 2),
            Check::Expired => (false, true, u8::MAX, 20, 20, 2),
        };
        let stub = Stub::new(truncate, rotate, dropped, ttls, aliases);
        let stub = match check {
            Check::Retained => stub.no_cookie(),
            Check::Renewed => stub.renew_cookie(),
            _ => stub,
        };
        let delay = delay.map(Duration::from_millis);
        let allow = dropped != 0;
        let server = Server::try_from(stub).expect("refresh peer");
        let servers = config::Servers::try_new([server.addr()]).expect("refresh servers");
        let mut config = fixture::configure(servers, 1);
        let timeout = match delay {
            Some(delay) => delay
                .checked_add(Duration::from_secs(1))
                .expect("refresh timeout"),
            None => Duration::from_millis(20),
        };
        config.query.attempt_timeout = timeout;
        config.query.total_timeout = timeout;
        config.refresh.minimum = Duration::from_millis(1);
        config.refresh.backoff.base = Duration::from_millis(1);
        config.refresh.backoff.max = Duration::from_millis(1);
        config.refresh.maximum_ttl = Duration::from_millis(max);
        config.refresh.before = Duration::from_millis(max);
        config.refresh.stale = Duration::from_millis(stale);
        let run = Run::new(allow, limit);
        Peer::Refresh(server, delay).resolve(config, &run);

        match check {
            Check::Both(_) => assert_eq!(run.resolved.take()[0], BOTH),
            Check::Retained => {
                assert_eq!(run.published.take().len(), 3);
                let mut sets = run.resolved.take();
                sets[1].sort();
                assert_eq!(sets[1], BOTH);
            }
            Check::Renewed => assert_eq!(run.published.take().len(), 3),
            Check::Ttl(_, millis) => {
                assert_eq!(run.published.take()[0].ttl(), Duration::from_millis(millis));
            }
            Check::Replaced | Check::Zero | Check::Recovered | Check::Expired => {
                let mut sets = run.resolved.take();
                assert_eq!(sets[0], FIRST);
                match check {
                    Check::Zero => assert_eq!(run.failures.get(), 0),
                    Check::Recovered | Check::Expired => assert!(run.failures.get() > 0),
                    _ => {}
                }
                if matches!(check, Check::Expired) {
                    assert!(sets[1].is_empty());
                } else {
                    if !matches!(check, Check::Zero) {
                        sets[1].sort();
                    }
                    assert_eq!(sets[1], NEXT);
                }
            }
        }
    }
}
