use dope_manifold::network::listener::native::Fixed;
pub mod common;
use dope_test::turn::Reach as _;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{cell::Cell, rc::Rc};

use common::{
    manifold::listener::{
        egress::{
            App, Event, RESPONSE,
            apps::{Bounded, Direct, Stored, Writes},
        },
        pipeline::prefix::Admission,
    },
    scenario::case::Listener,
};
use dope_core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope_manifold::network::{
    conn::egress::{self, Pending, exec},
    wire::Identity,
};
use dope_manifold::{
    ConfigError,
    app::{creation, env::Bundle, receive},
    network::listener::{self, conn::write, handler},
    timing::Throughput,
};
use dope_net::{
    link::egress::{Config, Credit, Entries, Resident, ResidentSize},
    tcp::Tcp,
};
use dope_test::harness::Executor;
use dope_test::{
    alloc::Tracker,
    harness::{
        observe::Trace,
        peer,
        signals::{Gate, Progress as _},
    },
    reclaim::Reports,
};
use o3::buffer::{resident::bound, storage};

#[test]
fn releases_on_send_abort() {
    for (direct, abort, expected) in [
        (0, false, handler::Disposition::Sent),
        (1, false, handler::Disposition::Sent),
        (0, true, handler::Disposition::Closed),
    ] {
        let queue = if abort {
            Config::DEFAULT
        } else {
            let queue = Config::shared(Credit::new(Entries::new(4), Resident::new(64)));
            assert!(
                queue
                    .chunks(dope_core::io::transfer::NonZero::fixed_size::<
                        { write::HEADER_CAPACITY },
                    >())
                    .is_none()
            );
            queue
        };
        let setup = Listener::new::<4>(Default::default())
            .direct(direct)
            .egress(queue);
        assert_release::<exec::Fallible>(setup, abort, expected);
    }
}

#[test]
fn body_grant_rollback() {
    const BODY: usize = write::HEADER_CAPACITY;
    for (direct, credit) in [
        (0, Credit::fixed::<2, { 2 * BODY as u32 }>()),
        (1, Credit::fixed::<0, 0>()),
    ] {
        let setup = Listener::new::<2>(Default::default())
            .direct(direct)
            .egress(Config::shared(credit));
        assert_release::<exec::Guaranteed<bound::AtMost<BODY>>>(
            setup,
            false,
            handler::Disposition::Sent,
        );
    }
}

fn assert_release<M: exec::Mode + 'static>(
    setup: Listener,
    abort: bool,
    expected: handler::Disposition,
) {
    let closed = Gate::new();
    let released = Gate::new();
    let returned = Gate::new();
    let retired = Gate::new();
    let events = Rc::new(Trace::new());
    Writes::assert_reply(
        setup,
        App::<Fixed, false, M> {
            _native: Default::default(),
            response: RESPONSE,
            admitted: Gate::new(),
            closed: closed.clone(),
            released: released.clone(),
            returned: returned.clone(),
            retired: retired.clone(),
            abort,
            events: Rc::clone(&events),
        },
        &[&closed, &released, &returned, &retired],
        &[if abort { &[] } else { RESPONSE }],
    );
    let events = events.values().expect("egress observations");
    assert!(matches!(&*events, [
        Event::Chunk(peer, input),
        Event::Admitted(Admission::Committed, (0, 0), before, after),
        Event::Released(conn, body, 0, cause),
        Event::Retired(retired, 1, 1),
    ] if input == b"request" && peer == conn && conn == retired && body == RESPONSE && *cause == expected && after + 1 == *before));
}

#[test]
fn deferred_recv_at_close() {
    use common::manifold::{client::switch::terminal::queued, listener::coupled::QUEUED_BODY};
    use dope_core::{executor::session::PROPAGATE, io::socket::option};
    use dope_manifold::network::conn::Cause;
    use dope_net::tcp::StreamConfig;
    use std::time::Duration;

    type Env = Bundle<Tcp, Identity, Throughput>;
    let setup =
        Listener::<receive::Delivery<receive::Borrowed, false, true>>::new::<4>(Default::default())
            .direct(1)
            .egress(Config::shared(Credit::fixed::<0, 0>()))
            .stream(StreamConfig {
                send_buffer_size: Some(
                    option::Buffer::try_from(1024_usize).expect("socket buffer"),
                ),
                ..Default::default()
            });
    let settings = setup.settings::<KeyTag<0>, Env>().expect("listener layout");
    let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let fault = queued::State::try_reset().expect("receive reset");
    let app = App::<Fixed, true> {
        _native: Default::default(),
        response: &QUEUED_BODY,
        admitted: Gate::new(),
        closed: Gate::new(),
        released: Gate::new(),
        returned: Gate::new(),
        retired: Gate::new(),
        abort: false,
        events: Rc::new(Trace::new()),
    };
    let admitted = app.admitted.clone();
    let closed = app.closed.clone();
    let released = app.released.clone();
    let retired = app.retired.clone();
    let events = Rc::clone(&app.events);
    Executor((), settings)
        .try_run(&mut reports, |session, domains, seed| {
            let watch = listener::Watch::new();
            let inner = setup
                .try_build::<KeyTag<0>, _, Env, _>(
                    app,
                    Identity,
                    &watch,
                    session.driver(),
                    common::route(seed),
                    domains,
                )
                .expect("install listener");
            let peer = peer::Peer::at(inner.local_addr())
                .try_connect()
                .expect("connect peer");
            let host = queued::Host::install(inner, Some(Rc::clone(&fault)), None);
            PROPAGATE
                .run(session, host, Duration::from_secs(2), |case| {
                    peer.write_all(b"A").expect("first input");
                    case.reach(&admitted, 1);
                    peer.write_all(b"B").expect("parked input");
                    case.reach(&fault.queued, 1);
                    assert_eq!((closed.hits(), released.hits(), retired.hits()), (0, 0, 0));
                    peer.nonblock(true);
                    assert_eq!(case.drain(&peer), QUEUED_BODY.as_slice());
                    case.reach(&retired, 1);
                })
                .expect("normal close");
        })
        .expect("native lifecycle");
    reports.assert_empty();
    fault.assert_reset();
    assert_eq!((closed.hits(), retired.hits()), (1, 1));
    let events = events.values().expect("retirement events");
    assert!(matches!(&*events, [
        Event::Chunk(peer, input),
        Event::Admitted(Admission::Committed, _, _, _),
        Event::Released(conn, body, 0, handler::Disposition::Sent),
        Event::Receive(error, Cause::Handler),
        Event::Retired(retired, 1, 1),
    ] if input == b"A" && conn == peer && conn == retired && body == QUEUED_BODY.as_slice() && *error == fault.error));
}

#[test]
fn header_credit() {
    let body = &[0x5a; 2 * 1024 * 1024];
    let seen = Writes::default();
    Writes::assert_reply(
        Listener::new::<1>(Default::default()).minimal(),
        Direct {
            seen: &seen,
            body: Cell::new(Some(
                storage::Shared::try_copy(body).expect("body allocation"),
            )),
        },
        &[&seen.closed, &seen.retired],
        &[&[0xa5], body],
    );

    let seen = Writes::default();
    Writes::assert_reply(
        Listener::new::<2>(Default::default())
            .direct(0)
            .egress(Config::shared(Credit::fixed::<2, { 32 * 1024 }>())),
        Bounded(&seen),
        &[&seen.closed, &seen.retired],
        &[&[0xb5], RESPONSE, &[0xc5]],
    );
    assert!(seen.called.get());
}

#[test]
fn rejects_missing_capacity() {
    let seen = Writes::default();
    assert!(matches!(
        rejected_egress(Credit::fixed::<1, { write::HEADER_CAPACITY as u32 - 1 }>(), Bounded(&seen)),
        creation::Error::Config(ConfigError::ListenerBoundedEgress { body })
            if body == ResidentSize::ZERO
    ));
    assert!(matches!(
        rejected_egress(
            Credit::fixed::<1, { 2 * write::HEADER_CAPACITY as u32 }>(),
            Direct {
                seen: &seen,
                body: Cell::new(None)
            }
        ),
        creation::Error::Config(ConfigError::ListenerUnboundedEgress)
    ));
    assert!(!seen.entered.get());
}

fn rejected_egress<A>(credit: Credit, app: A) -> creation::Error
where
    for<'d> A: handler::Application<
            'd,
            'd,
            KeyTag<0>,
            Input = receive::Delivery<receive::Borrowed, false, false>,
            Wire = Identity,
            Native = Fixed,
            Peer = (),
        >,
{
    let setup = Listener::<receive::Delivery<receive::Borrowed, false, false>>::new::<1>(
        Default::default(),
    )
    .direct(0)
    .egress(Config::shared(credit));
    let settings = setup
        .settings::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener resource claim");
    let mut reports = Reports::new(settings, [<FrameworkTag<kind::Any> as Tag>::ROUTE]);
    let cause = Executor((), settings)
        .try_run(&mut reports, |session, domains, seed| {
            let watch = listener::Watch::new();
            setup
                .try_build::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _>(
                    app,
                    Identity,
                    &watch,
                    session.driver(),
                    common::route(seed),
                    domains,
                )
                .err()
                .expect("invalid egress geometry")
        })
        .expect("native lifecycle");
    reports.assert_empty();
    cause
}

#[test]
fn stored_custody() {
    use common::manifold::listener::finish::teardown::Teardown;

    let released = Gate::new();
    let retired = Gate::new();
    let events = Trace::new();
    let setup = Listener::new::<1>(Default::default())
        .direct(0)
        .egress(Config::shared(Credit::fixed::<
            2,
            { write::HEADER_CAPACITY as u32 },
        >()));
    setup
        .run::<Bundle<Tcp, Teardown, Throughput>, _, _, _>(
            Stored {
                released: released.clone(),
                retired: retired.clone(),
                events: &events,
            },
            Teardown,
            |case| {
                for (request, count) in [(b'S', 1), (b'T', 2)] {
                    peer::Peer::at(case.inspect().local_addr())
                        .exchange(vec![request], |peer| {
                            case.reach(&retired, count);
                            assert_eq!(
                                peer.finish().expect("finish peer").expect("peer response"),
                                RESPONSE,
                            );
                        })
                        .expect("spawn peer");
                    assert_eq!((released.hits(), retired.hits()), (3 * count, count));
                }
            },
        )
        .expect("listener lifecycle");
    let events = events.values().expect("stored observations");
    assert_eq!(events.len(), 12);
    for (run, base) in events.as_chunks::<6>().0.iter().zip([0, 3]) {
        assert!(matches!(run, [
            Event::Stored(before, start, Pending::Absent),
            Event::Stored(discarded, first, Pending::Absent),
            Event::Measured(expected, Err(egress::Failure::Bound { charge, maximum: 0 })),
            Event::Stored(rejected, second, Pending::Absent),
            Event::Published(Ok(())),
            Event::Stored(published, held, Pending::Present),
        ] if (*start, *first, *second, *held) == (base, base + 1, base + 2, base + 2)
            && before == discarded && discarded == rejected
            && before.checked_sub(1) == Some(*published) && expected == charge));
    }
}
