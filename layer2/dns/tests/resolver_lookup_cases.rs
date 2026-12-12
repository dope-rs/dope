pub mod common;
use dope::core::driver::life::domain;

use std::{
    iter,
    net::SocketAddr,
    task::Poll,
    time::{Duration, Instant},
};

use dope::{
    core::{
        Errno,
        driver::settings,
        executor::{session::PROPAGATE, task::PollFn},
        io::datagram::ReceiveError,
        platform::thread::Join,
    },
    manifold::{app::creation, client::close, timing::Balanced},
    runtime::process::STACK,
};
use dope_dns::{
    config, host,
    lookup::{
        create,
        error::{self, Error, Kind, Malformed, Packet},
        refresh::Transport,
    },
};
use dope_test::{alloc::Tracker, fibers, harness::scenario::TIMEOUT, reclaim::Events};

use dope::manifold::service::discover::{self, PollAt as _, RefreshAt as _};

use crate::common::{
    fixture,
    lookup::{
        cases::*,
        failure::Run,
        server::{Alter, Cookie, Mode, Peer, QUESTION, Reply},
    },
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

type Answer = Result<Option<SocketAddr>, Error<error::Completion<1>>>;

#[test]
fn reclaims_live_lane() {
    let server = Peer::new(FILTER, 2).expect("two-lane peer");
    let servers = config::Servers::try_new([server.addr]).expect("configured DNS peer");
    let (lookup, worker) = Join::scope(server, STACK, |worker| {
        let result = resolve_configured::<2>("api.example:443", fixture::configure(servers, 1));
        (result, worker.finish())
    })
    .expect("two-lane worker start");
    let (result, received) = lookup.expect("two-lane fixture plan");
    assert_eq!(worker.expect("live lane response"), 2);
    assert!(received.is_empty());
    check(result, Ok(1));
}

#[test]
fn reports_receive_errors() {
    use dope::core::io::datagram::{Cause, ReceiveError};

    let receive = settings::Config::for_profile::<Balanced>().receive();
    let capacity = receive.buffer_len().into_nonzero().get() as usize
        - settings::Receive::MIN_DATAGRAM_SLOT.into_nonzero().get() as usize
        + 1;
    let payload = vec![0; capacity + 1];
    let server = Peer::new(Mode::Oversized(&payload), 2).expect("oversized datagram peer");
    let servers = config::Servers::try_new([server.addr]).expect("configured DNS peer");
    let (lookup, worker) = Join::scope(server, STACK, |worker| {
        let result = resolve_configured::<1>("api.example:443", fixture::configure(servers, 1));
        (result, worker.finish())
    })
    .expect("DNS worker start");
    let (result, received) = lookup.expect("datagram fixture plan");
    assert_eq!(worker.expect("oversized peer finished"), 2);
    check(result, Ok(11));
    assert_eq!(
        received.len(),
        2,
        "each malformed receive must be observed: {received:?}"
    );
    let expected = [payload.len(), capacity].map(|payload| {
        ReceiveError::Truncated(Cause::Flags {
            actual: libc::MSG_TRUNC as u32,
            payload,
            stored: capacity,
        })
    });
    for cause in received {
        assert!(
            expected.contains(&cause),
            "unexpected native receive report: {cause:?}"
        );
    }
}

#[test]
fn alias_paths() {
    for (mode, want) in [
        (Mode::Stream(Reply::Interleaved), CAPACITY),
        (
            Mode::Reply(Reply::Aliases([
                (QUESTION, b"\x04edge\x07example\0"),
                (QUESTION, b"\x04EDGE\x07EXAMPLE\0"),
            ])),
            Ok(2),
        ),
        (
            Mode::Stream(Reply::Aliases([
                (QUESTION, b"\x04edge\x07example\0"),
                (QUESTION, b"\x04next\x07example\0"),
            ])),
            Err(Kind::Malformed(Malformed::AliasConflict)),
        ),
        (
            Mode::Reply(Reply::Aliases([
                (b"\x04edge\xc0\x10", b"\x04last\xc0\x10"),
                (QUESTION, b"\x04EDGE\x07EXAMPLE\0"),
            ])),
            Ok(2),
        ),
        (
            Mode::Reply(Reply::Alias(None, QUESTION)),
            Err(Kind::Malformed(Malformed::AliasHops {
                actual: 17,
                maximum: 16,
            })),
        ),
        (
            Mode::Stream(Reply::Alias(None, b"\x03api\xc0\x0d")),
            Err(Kind::Malformed(Malformed::Packet(Packet::Label {
                offset: 13,
                value: b'a',
            }))),
        ),
        (
            Mode::Stream(Reply::Aliases([
                (QUESTION, b"\xc0\x0d"),
                (QUESTION, b"\xc0\x0d"),
            ])),
            Err(Kind::Malformed(Malformed::Packet(Packet::Label {
                offset: 13,
                value: b'a',
            }))),
        ),
    ] {
        response("api.example:443", mode, 2, 1, want);
    }
}

#[test]
fn alias_record_limit() {
    response(
        "api.example:443",
        Mode::Stream(Reply::Repeated(34, false)),
        2,
        1,
        Err(Kind::Malformed(Malformed::AliasRecords {
            actual: 34,
            maximum: 32,
        })),
    );
}

#[test]
fn response_scenarios() {
    for (mode, rounds, tries, want) in [
        (FILTER, 2, 1, Ok(1)),
        (ALIAS, 2, 1, Ok(2)),
        (Mode::Follow(b"\x04edge\xc0\x10"), 3, 1, Ok(12)),
        (
            Mode::Reply(Reply::Alias(None, b"\0")),
            2,
            1,
            Err(Kind::Malformed(Malformed::Name(host::Error::NoLabels))),
        ),
        (
            Mode::Reply(Reply::Alias(None, b"\x04-bad\xc0\x10")),
            2,
            1,
            Err(Kind::Malformed(Malformed::Name(host::Error::LabelHyphen {
                index: 0,
                offset: 0,
            }))),
        ),
        (
            Mode::Reply(Reply::Alias(None, b"\x04-bad\x07example\0")),
            2,
            1,
            Err(Kind::Malformed(Malformed::Name(host::Error::LabelHyphen {
                index: 0,
                offset: 0,
            }))),
        ),
        (
            Mode::Reply(Reply::Alias(None, b"\x04b!ad\x07example\0")),
            2,
            1,
            Err(Kind::Malformed(Malformed::Name(
                host::Error::LabelCharacter {
                    index: 0,
                    offset: 1,
                    value: b'!',
                },
            ))),
        ),
        (FULL, 2, 1, CAPACITY),
        (Mode::Reply(Reply::Family), 2, 1, CAPACITY),
        (Mode::Reply(Reply::Name), 2, 1, Err(Kind::Name)),
        (Mode::Reply(Reply::Empty), 2, 1, Err(Kind::Empty)),
        (Mode::Code(2), 2, 1, Err(Kind::Server { code: 2 })),
        (Mode::Malformed(true), 2, 2, Ok(3)),
        (
            Mode::Malformed(false),
            2,
            1,
            Err(Kind::Malformed(Malformed::Packet(Packet::Truncated {
                offset: 2,
                required: 2,
                actual: 0,
            }))),
        ),
        (Mode::Close(true), 2, 2, Ok(6)),
        (
            Mode::Close(false),
            2,
            1,
            Err(Kind::Close {
                reason: close::Reason::Remote,
            }),
        ),
        (Mode::Cookie(Cookie::Missing), 2, 1, Ok(8)),
        (Mode::Code(2048), 2, 1, Err(Kind::Server { code: 2048 })),
        (Mode::Alter(Alter::Wrong), 2, 1, Ok(10)),
        (Mode::Alter(Alter::Duplicate), 2, 1, Ok(9)),
        (Mode::Alter(Alter::Trailing), 2, 1, Ok(10)),
        (Mode::Alter(Alter::Forward), 2, 1, Ok(10)),
        (Mode::Alter(Alter::AliasConflict), 2, 1, Ok(10)),
    ] {
        response("api.example:443", mode, rounds, tries, want);
    }
}

fn response(target: &str, mode: Mode<'_>, rounds: usize, tries: u8, want: Result<u8, Kind>) {
    let server = (Peer::new(mode, rounds)).expect("DNS fixture server must start");
    let servers =
        config::Servers::try_new([server.addr]).expect("fixture server list must be valid");
    let ((out, start), worker) = Join::scope(server, STACK, |worker| {
        let start = Instant::now();
        let out = resolve(
            target,
            servers,
            tries,
            Duration::from_secs(1),
            Duration::from_secs(u64::from(tries)),
        );
        ((out, start), worker.finish())
    })
    .expect("DNS worker start");
    worker.expect("DNS fixture server must finish");
    check(out.expect("response fixture plan"), want);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "retry waited for timeout"
    );
}

#[test]
fn retries_bad_cookie_once() {
    for (mode, bind) in [
        (Cookie::Bad, [127, 0, 0, 1]),
        (Cookie::Renew, [127, 0, 0, 1]),
        (Cookie::Renew, [0, 0, 0, 0]),
    ] {
        let server = Peer::new(Mode::Cookie(mode), 4).expect("start cookie challenge peer");
        let servers = config::Servers::try_new([server.addr]).expect("cookie challenge server");
        let mut config = fixture::configure(servers, 1);
        config.bind = SocketAddr::from((bind, 0));
        let (lookup, worker) = Join::scope(server, STACK, |worker| {
            let result = resolve_configured::<1>("api.example:443", config);
            (result, worker.finish())
        })
        .expect("cookie worker start");
        let (result, received) = lookup.expect("cookie fixture plan");
        check(result, Ok(8));
        assert!(received.is_empty(), "cookie source receive failed");
        assert_eq!(worker.expect("cookie exchange"), 4);
    }
}

#[test]
fn bounds_alias_deadline() {
    let delay = Duration::from_millis(35);
    let server = (Peer::new(Mode::Delay(delay), 3)).expect("DNS fixture server must start");
    let servers =
        config::Servers::try_new([server.addr]).expect("fixture server list must be valid");
    let attempt = Duration::from_millis(120);
    let total = Duration::from_millis(260);
    let ((out, elapsed), worker) = Join::scope(server, STACK, |worker| {
        let start = Instant::now();
        let out = resolve("api.example:443", servers, 3, attempt, total);
        ((out, start.elapsed()), worker.finish())
    })
    .expect("DNS worker start");
    let count = worker.expect("DNS fixture server must finish");
    check(out.expect("alias fixture plan"), Err(Kind::Timeout));
    assert!(count >= 3, "alias chain did not span multiple hops");
    assert!(
        elapsed + Duration::from_millis(60) >= total,
        "deadline fired early"
    );
    assert!(
        elapsed < total + Duration::from_millis(450),
        "alias extended deadline"
    );
}

#[test]
fn kernel_failures() {
    let bad = SocketAddr::from(([255, 255, 255, 255], 53));
    let limit = Duration::from_secs(2);
    let start = Instant::now();
    let servers = config::Servers::try_new([bad]).expect("fixture server list must be valid");
    let out = resolve("api.example:443", servers, 1, limit, limit);
    let elapsed = start.elapsed();
    let errno = match out.expect("kernel fixture plan") {
        Err(Error::Query {
            kind: Kind::Transport { errno },
            ..
        }) => Some(errno),
        _ => None,
    }
    .expect("kernel failure must preserve its numeric errno");

    assert!(
        errno == Errno::try_from(libc::EACCES).expect("errno")
            || errno == Errno::try_from(libc::EPERM).expect("errno")
    );
    assert!(elapsed < limit, "kernel failure waited for timeout");

    static NEXT: [[u8; 4]; 1] = [[192, 0, 2, 5]];
    let server = (Peer::new(Mode::Reply(Reply::Addrs(&NEXT, false, false)), 2))
        .expect("DNS fixture server must start");
    let list =
        (config::Servers::try_new([bad, server.addr])).expect("fixture server list must be valid");
    let ((out, elapsed), worker) = Join::scope(server, STACK, |worker| {
        let start = Instant::now();
        let out = resolve("api.example:443", list, 2, limit, limit * 2);
        ((out, start.elapsed()), worker.finish())
    })
    .expect("DNS worker start");
    worker.expect("DNS fixture server must finish");
    check(out.expect("retry fixture plan"), Ok(5));
    assert!(elapsed < limit, "kernel retry waited for timeout");
}

#[test]
fn cycles_servers() {
    for count in 1..=4 {
        let server = Peer::new(Mode::Refused, 3).expect("start cyclic resolver fixture");
        let addrs = iter::once(server.addr)
            .chain((1..count).map(|offset| SocketAddr::from(([255, 255, 255, 255], 53 + offset))));
        let servers = config::Servers::try_new(addrs).expect("distinct configured servers");
        let limit = Duration::from_secs(1);
        let (out, worker) = Join::scope(server, STACK, |worker| {
            let out = resolve(
                "api.example:443",
                servers,
                count as u8 + 1,
                limit,
                limit * u32::from(count + 1),
            );
            (out, worker.finish())
        })
        .expect("cyclic resolver worker start");
        assert_eq!(worker.expect("complete cyclic resolver fixture"), 3);
        check(out.expect("cyclic fixture plan"), Ok(4));
    }
}

#[test]
fn fills_maximum_query() {
    let target = format!(
        "{}.{}.{}.{}:443",
        "a".repeat(63),
        "b".repeat(63),
        "c".repeat(63),
        "d".repeat(61),
    );
    for (mode, rounds, want) in [(Mode::Refused, 3, 4), (Mode::Partial, 2, 7)] {
        response(&target, mode, rounds, 2, Ok(want));
    }
}

fn check(out: Answer, want: Result<u8, Kind>) {
    match want {
        Ok(last) => {
            let address = out.expect("resolved address");
            assert_eq!(address, Some(SocketAddr::from(([192, 0, 2, last], 443))));
        }
        Err(kind) => {
            assert!(matches!(out, Err(Error::Query { kind: actual, .. }) if actual == kind));
        }
    }
}

fn resolve(
    target: &str,
    servers: config::Servers,
    tries: u8,
    attempt: Duration,
    total: Duration,
) -> Result<Answer, fixture::Prepare> {
    let mut config = fixture::configure(servers, tries);
    config.query.attempt_timeout = attempt;
    config.query.total_timeout = total;
    let (result, received) = resolve_configured::<1>(target, config)?;
    assert!(
        received.is_empty(),
        "unexpected DNS receive failure: {received:?}"
    );
    Ok(result)
}

fn resolve_configured<const LANES: usize>(
    target: &str,
    cfg: config::Config,
) -> Result<(Answer, Vec<ReceiveError>), fixture::Prepare> {
    let mut received = Vec::new();
    let (storage, plan, layout) = fixture::prepare::<4, LANES, 1>(cfg, &mut received)?;
    let mut reports = Events::default();
    let resolved = domain::Generation::try_new(layout, &mut Default::default())
        .unwrap_or_else(|error| panic!("DNS driver: {:?}", error.kind()))
        .try_run(
            storage,
            plan,
            |plan, storage, core, domains, seed| {
                let resolver = fixture::bind(
                    plan,
                    storage.pinned().get_ref(),
                    core.driver(),
                    domains,
                    seed,
                )?;
                let now = (LANES == 2).then(|| core.driver().driver_ref().clock().now());
                Ok::<_, creation::Error>(PROPAGATE.run(
                    core,
                    resolver,
                    TIMEOUT,
                    |app| -> Result<Result<Option<SocketAddr>, Error<error::Completion<1>>>, Run> {
                        let resolver = app.root_client();
                        let target = dope_dns::Target::parse(target).map_err(Run::Target)?;
                        let (mut query, _held) = if let Some(now) = now {
                            let spare = target.try_clone().map_err(Run::Exhausted)?;
                            let mut lane = resolver
                                .discovery::<Transport>(app.state_token(), spare)
                                .map_err(Run::Create)?;
                            if lane.target() != target.as_ref() {
                                return Err(Run::TargetClone);
                            }
                            let second = target.try_clone().map_err(Run::Exhausted)?;
                            let mut second = resolver
                                .discovery::<Transport>(app.state_token(), second)
                                .map_err(Run::Create)?;
                            let overflow = target.try_clone().map_err(Run::Exhausted)?;
                            match resolver.discovery::<Transport>(app.state_token(), overflow) {
                                Err(create::Error::LaneCapacity {
                                    target: rejected,
                                    capacity,
                                }) if capacity == LANES && rejected.as_ref() == target.as_ref() => {
                                }
                                Err(error) => return Err(Run::Create(error)),
                                Ok(_) => return Err(Run::LaneAdmission),
                            }
                            for query in [&mut lane, &mut second] {
                                query.refresh_at(now, discover::Reason::Startup);
                                if !matches!(
                                    query.poll_at(app.state_token(), now, &mut None),
                                    discover::Action::Pending { .. }
                                ) {
                                    return Err(Run::LaneAdmission);
                                }
                            }
                            drop(lane);
                            let reused = resolver
                                .discovery::<Transport>(app.state_token(), target)
                                .map_err(Run::Create)?;
                            (second, Some(reused))
                        } else {
                            let query = resolver
                                .discovery::<Transport>(app.state_token(), target)
                                .map_err(Run::Create)?;
                            (query, None)
                        };
                        let mut start = now.is_some();
                        fibers::TEST
                            .try_run(
                                app,
                                PollFn::new(move |cx| {
                                    let now = cx.driver().driver_ref().clock().now();
                                    let mut slot = None;
                                    let (action, count) = Tracker::count(|| {
                                        if !start {
                                            query.refresh_at(now, discover::Reason::Startup);
                                            start = true;
                                        }
                                        let token = cx.driver().state_token();
                                        let action = query.poll_at(token, now, &mut slot);
                                        if matches!(action, discover::Action::Pending { .. })
                                            && !matches!(
                                                query.poll_at(token, now, &mut None),
                                                discover::Action::Pending { .. }
                                            )
                                        {
                                            return Err(Run::Repeated);
                                        }
                                        Ok(action)
                                    });
                                    if count != 0 {
                                        return Poll::Ready(Err(Run::Allocated(count)));
                                    }
                                    let action = match action {
                                        Ok(action) => action,
                                        Err(error) => return Poll::Ready(Err(error)),
                                    };
                                    match action {
                                        discover::Action::Pending { .. }
                                        | discover::Action::Stale { .. }
                                        | discover::Action::Expired { .. } => {}
                                        discover::Action::Published { snapshot, .. } => {
                                            return Poll::Ready(Ok(Ok(snapshot
                                                .endpoints()
                                                .first()
                                                .map(|item| *item.id()))));
                                        }
                                        discover::Action::Failed { error, .. } => {
                                            return Poll::Ready(Ok(Err(error)));
                                        }
                                    }
                                    cx.wake();
                                    Poll::Pending
                                }),
                            )
                            .map_err(Run::Fiber)?
                    },
                ))
            },
            &mut reports,
        )
        .unwrap_or_else(|error| panic!("DNS scope: {:?}", error.cause().map_storage(|e| &e.cause)));
    for report in reports.0 {
        fixture::reclaim(report).expect("DNS reclaim");
    }
    let resolved = resolved
        .expect("DNS install")
        .expect("DNS session")
        .expect("DNS lookup application");
    Ok((resolved, received))
}
