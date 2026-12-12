use dope_manifold::network::listener::native::Fixed;
pub mod common;
use dope_test::fibers::Reach as _;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use std::{cell::Cell, rc::Rc};

use common::{
    manifold::listener::{
        egress::{
            App, Event, RESPONSE,
            apps::{Bounded, Direct, Stored},
        },
        pipeline::prefix::Admission,
    },
    scenario::case::Listener,
};
use dope_core::driver::route::{FrameworkTag, KeyTag, Tag, kind};
use dope_manifold::network::{
    conn::egress::{self, Pending},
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
use o3::buffer::storage;

#[test]
fn releases_on_send_abort() {
    for (direct, abort, expected) in [
        (0, false, handler::Disposition::Sent),
        (1, false, handler::Disposition::Sent),
        (0, true, handler::Disposition::Closed),
    ] {
        let closed = Gate::new();
        let released = Gate::new();
        let returned = Gate::new();
        let retired = Gate::new();
        let events = Rc::new(Trace::new());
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
        setup
            .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
                App::<Fixed> {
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
                Identity,
                |case| {
                    peer::Peer::at(case.inspect().local_addr())
                        .exchange(b"request".to_vec(), |peer| {
                            case.reach(&closed, 1);
                            case.reach(&released, 1);
                            case.reach(&returned, 1);
                            case.reach(&retired, 1);
                            let response = peer
                                .finish()
                                .expect("finish client peer")
                                .expect("client peer failed");
                            if abort {
                                assert!(response.is_empty());
                            } else {
                                assert_eq!(response, RESPONSE);
                            }
                            assert_eq!(
                                released.hits(),
                                1,
                                "payload owner must retire exactly once"
                            );
                            assert_eq!(returned.hits(), 1, "owner must cross one release callback");
                            assert_eq!(retired.hits(), 1, "retirement audit must run exactly once");
                        })
                        .expect("spawn egress peer");
                },
            )
            .expect("listener lifecycle");
        let events = events.values().expect("egress observations");
        assert!(matches!(&*events, [
            Event::Chunk(peer, input),
            Event::Admitted(Admission::Committed, (0, 0), before, after),
            Event::Released(conn, body, 0, cause),
            Event::Retired(retired, 1, 1),
        ] if input == b"request" && peer == conn && conn == retired && body == RESPONSE && *cause == expected && after + 1 == *before));
    }
}

#[test]
fn unbounded_uses_fallback() {
    let closed = Gate::new();
    let retired = Gate::new();
    let setup = Listener::new::<1>(Default::default()).minimal();
    setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Direct {
                closed: closed.clone(),
                retired: retired.clone(),
                body: Cell::new(Some(
                    storage::Shared::try_copy(&[0x5a; 2 * 1024 * 1024]).expect("body allocation"),
                )),
                observe: |event| assert!(matches!(event, Event::Written(Some(_), (0, 0)))),
            },
            Identity,
            |case| {
                peer::Peer::at(case.inspect().local_addr())
                    .exchange(b"request".to_vec(), |peer| {
                        case.reach(&closed, 1);
                        case.reach(&retired, 1);
                        let response = peer
                            .finish()
                            .expect("finish client peer")
                            .expect("client peer failed");
                        assert_eq!(response.len(), 1 + 2 * 1024 * 1024);
                        assert_eq!(response[0], 0xa5);
                        assert!(response[1..].iter().all(|byte| *byte == 0x5a));
                    })
                    .expect("spawn egress peer");
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn bounded_uses_queue() {
    let closed = Gate::new();
    let retired = Gate::new();
    let called = Rc::new(Cell::new(false));
    let setup = Listener::new::<2>(Default::default())
        .direct(0)
        .egress(Config::shared(Credit::fixed::<2, { 32 * 1024 }>()));
    setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Bounded {
                closed: closed.clone(),
                retired: retired.clone(),
                called: called.clone(),
                observe: |event| {
                    assert!(match event {
                        Event::Resident(body) => body == Some(ResidentSize::ZERO),
                        Event::Written(body, allocations) =>
                            body.is_some() && allocations == (0, 0),
                        Event::Deferred {
                            body,
                            called,
                            result,
                        } =>
                            body.is_none()
                                && !called
                                && matches!(
                                    result,
                                    Err(write::error::Admission::Deferred(
                                        write::Deferred::Capacity
                                    ))
                                ),
                        Event::Activated { body, result } =>
                            !matches!(body, Some(Some(_)))
                                && matches!(
                                    result,
                                    Ok(()) | Err(write::error::Admission::Deferred(_))
                                ),
                        _ => false,
                    })
                },
            },
            Identity,
            |case| {
                peer::Peer::at(case.inspect().local_addr())
                    .exchange(b"request".to_vec(), |peer| {
                        case.reach(&closed, 1);
                        case.reach(&retired, 1);
                        let response = peer
                            .finish()
                            .expect("finish client peer")
                            .expect("client peer failed");
                        assert_eq!(response[0], 0xb5);
                        assert_eq!(&response[1..response.len() - 1], RESPONSE);
                        assert_eq!(response.last(), Some(&0xc5));
                        assert!(
                            called.get(),
                            "the deferred builder must resume after credit release"
                        );
                    })
                    .expect("spawn egress peer");
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn bounded_needs_egress() {
    let entered = Cell::new(false);
    let app = Bounded {
        closed: Gate::new(),
        retired: Gate::new(),
        called: Rc::new(Cell::new(false)),
        observe: |_| entered.set(true),
    };
    assert!(matches!(
        rejected_egress(Credit::fixed::<1, { write::HEADER_CAPACITY as u32 - 1 }>(), app),
        creation::Error::Config(ConfigError::ListenerBoundedEgress { body })
            if body == ResidentSize::ZERO
    ));
    assert!(!entered.get());
}

#[test]
fn unbounded_needs_direct() {
    let entered = Cell::new(false);
    let app = Direct {
        closed: Gate::new(),
        retired: Gate::new(),
        body: Cell::new(None),
        observe: |_| entered.set(true),
    };
    assert!(matches!(
        rejected_egress(
            Credit::fixed::<1, { 2 * write::HEADER_CAPACITY as u32 }>(),
            app
        ),
        creation::Error::Config(ConfigError::ListenerUnboundedEgress)
    ));
    assert!(!entered.get());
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
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Stored {
                released: released.clone(),
                retired: retired.clone(),
                events: &events,
            },
            Identity,
            |case| {
                peer::Peer::at(case.inspect().local_addr())
                    .exchange(b"S".to_vec(), |peer| {
                        case.reach(&retired, 1);
                        assert_eq!(
                            peer.finish().expect("finish peer").expect("peer response"),
                            RESPONSE,
                        );
                    })
                    .expect("spawn peer");
            },
        )
        .expect("listener lifecycle");
    assert!(matches!(&*events.values().expect("stored observations"), [
        Event::Stored(before, 0, Pending::Absent),
        Event::Stored(discarded, 1, Pending::Absent),
        Event::Measured(expected, Err(egress::Failure::Bound { charge, maximum: 0 })),
        Event::Stored(rejected, 2, Pending::Absent),
        Event::Published(Ok(())),
        Event::Stored(published, 2, Pending::Present),
    ] if before == discarded && discarded == rejected
        && before.checked_sub(1) == Some(*published) && expected == charge));
    assert_eq!((released.hits(), retired.hits()), (3, 1));
}
