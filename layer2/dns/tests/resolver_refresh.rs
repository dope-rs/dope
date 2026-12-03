use dope::core::executor::{Build as _, session::Session};
pub mod common;

use std::time::Duration;

use crate::common::refresh::{BOTH, FIRST, NEXT, server::Stub};

#[test]
fn stops_pending_datagram() {
    use std::cell::Cell;

    use dope::manifold::{
        network::datagram::RejectCause,
        service::discover::{self, PollAt as _, RefreshAt as _},
    };
    use dope_dns::{
        Target, config,
        lookup::{error, refresh::Transport},
    };
    use dope_test::{harness::scenario, reclaim::Events};

    use crate::common::{fixture, refresh};

    let servers = config::Servers::try_new([fixture::SERVER]).expect("DNS server");
    let mut config = fixture::configure(servers, 1);
    config.query.attempt_timeout = Duration::from_secs(60);
    config.query.total_timeout = Duration::from_secs(60);
    let run = refresh::Run::new(false, 1);
    let mut received = Vec::new();
    let (storage, plan, layout) = fixture::try_prepare::<
        { refresh::OUTBOUND },
        { refresh::LANES },
        { refresh::ADDRESSES },
    >(config, &mut received)
    .expect("DNS resources");
    let mut reports = Events::default();
    ().run(
        layout,
        storage,
        plan,
        &mut reports,
        |plan, storage, core| {
            let target = Target::parse("pending.example:443").expect("DNS target");
            let owner = plan
                .bind(storage.pinned().get_ref(), core.driver())
                .expect("DNS install");
            let (result, ()) = Session::lend(core, owner, |core, head| {
                let resolver = head.root_client();
                let mut session = match Session::admit(core, head, None) {
                    Ok(session) => session,
                    Err(done) => return (done, ()),
                };
                let now = session.driver().driver_ref().clock().now();
                let mut query =
                    match resolver.discovery::<Transport>(session.driver().state_token(), target) {
                        Ok(query) => query,
                        Err(error) => return (session.reject(error), ()),
                    };
                query.refresh_at(now, discover::Reason::Startup);
                assert!(matches!(
                    query.poll_at(session.driver().state_token(), now),
                    discover::Action::Pending { .. }
                ));
                let next = Cell::new(Some(now.into()));
                let app = refresh::Resolution {
                    discovery: query,
                    run: &run,
                    next: &next,
                };
                let done = session
                    .with_quiesce(app, scenario::TIMEOUT, |_| Ok::<(), refresh::Advance>(()));
                (done, ())
            });
            result
                .expect("pending DNS shutdown")
                .expect("DNS application");
        },
        |result| {
            result.expect("DNS scope");
        },
    );
    for report in reports.0 {
        fixture::reclaim(report).expect("DNS reclaim");
    }
    assert!(matches!(
        run.fault.take(),
        Some(refresh::Advance::Query(error::Error::Query {
            kind: error::Kind::Datagram(error::Datagram::Rejected(RejectCause::Inactive)),
            ..
        }))
    ));
    assert_eq!(run.failures.get(), 1);
    assert!(received.is_empty(), "unexpected DNS receive: {received:?}");
}

#[test]
fn publishes_both() {
    for truncate in [false, true] {
        let mut values = Stub::new(truncate, false, 0, &[30], None)
            .run(60_000, 60_000, 1, None)
            .expect("DNS refresh server")
            .resolved
            .take();
        values[0].sort();
        assert_eq!(values[0], BOTH);
    }
}

#[test]
fn retains_stream_cookie() {
    let run = Stub::new(false, true, 0, &[30], None)
        .missing_cookie()
        .run(200, 200, 3, None)
        .expect("DNS cookie retention");
    assert_eq!(run.published.take().len(), 3);
    let mut resolved = run.resolved.take();
    resolved[1].sort();
    assert_eq!(resolved[1], BOTH);
}

#[test]
fn renews_cached_cookie() {
    let run = Stub::new(false, true, 0, &[30], None)
        .renew_cookie()
        .run(200, 200, 3, None)
        .expect("DNS cookie renewal");
    assert_eq!(run.published.take().len(), 3);
}

#[test]
fn ttl_replaces() {
    let sets = Stub::new(false, true, 0, &[30], None)
        .run(200, 200, 2, None)
        .expect("DNS refresh server")
        .resolved
        .take();
    let mut next = sets[1].clone();
    next.sort();
    assert_eq!(sets[0], FIRST);
    assert_eq!(next, NEXT);
}

#[test]
fn zero_ttl_keeps() {
    let run = Stub::new(false, true, 0, &[0], None)
        .run(60_000, 50, 2, None)
        .expect("DNS refresh server");
    let sets = run.resolved.take();
    assert_eq!(run.failures.get(), 0);
    assert_eq!(sets[0], FIRST);
    assert_eq!(sets[1], NEXT);
}

#[test]
fn expires_at_minimum() {
    for (rotate, ttls, aliases, delay, millis) in [
        (true, &[0x8000_0000][..], None, None, 0),
        (true, &[30, 1], None, None, 1000),
        (true, &[30], Some(&[30, 1][..]), Some(500), 500),
        (true, &[30], Some(&[1]), Some(1500), 0),
        (false, &[1], Some(&[30]), Some(500), 500),
    ] {
        let meta = Stub::new(false, rotate, 0, ttls, aliases)
            .run(60_000, 50, 1, delay.map(Duration::from_millis))
            .expect("DNS refresh server")
            .published
            .take();
        assert_eq!(meta[0].ttl(), Duration::from_millis(millis));
    }
}

#[test]
fn stale_recovers() {
    let run = Stub::new(false, true, 2, &[30], None)
        .run(20, 100, 2, None)
        .expect("DNS refresh server");
    let sets = run.resolved.take();
    let mut next = sets[1].clone();
    next.sort();
    assert!(run.failures.get() > 0);
    assert_eq!(sets[0], FIRST);
    assert_eq!(next, NEXT);
}

#[test]
fn stale_expires() {
    let run = Stub::new(false, true, u8::MAX, &[30], None)
        .run(20, 20, 2, None)
        .expect("DNS refresh server");
    let sets = run.resolved.take();
    assert!(run.failures.get() > 0);
    assert_eq!(sets[0], FIRST);
    assert!(sets[1].is_empty());
}
