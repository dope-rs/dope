pub mod common;

use common::manifold::listener::reached;

use std::{cell::Cell, rc::Rc, time::Instant};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use common::{
    manifold::listener::{
        coupled::QUEUED_BODY,
        pipeline::{
            admit, body,
            prefix::{Admission, Attempt, Prefix, Seen, State},
            wake::{self, Wake, Zero, ZeroEvent},
        },
    },
    scenario::case::listener::Listener,
};
use dope_core::driver::route::KeyTag;
use dope_manifold::{app::env::Bundle, network::listener::conn::write, timing::Throughput};
use dope_manifold::network::connection::egress;
use dope_net::tcp::Tcp;
use dope_manifold::network::wire::Identity;
use dope_test::{
    alloc::Tracker,
    fibers,
    harness::{
        GUARD,
        peer::{self, Peer},
        signals::{Gate, Progress as _},
    },
};

#[test]
fn queued_writes_survive() {
    let mut want = Vec::new();
    want.extend_from_slice(admit::FIRST_HEADER);
    want.extend_from_slice(admit::FIRST_BODY);
    want.extend_from_slice(admit::SECOND_HEADER);
    want.extend_from_slice(admit::SECOND_BODY);
    want.extend_from_slice(admit::THIRD_HEADER);
    want.extend_from_slice(admit::THIRD_BODY);
    want.extend_from_slice(admit::FIRST_REPLY.as_ref());
    want.extend_from_slice(admit::SECOND_REPLY.as_ref());
    let gate = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let scenario_listener = Listener::new::<64>(Default::default()).direct(0);
    let (scenario_application, scenario_wire) = (
        admit::Admit {
            gate: gate.clone(),
            events: Rc::clone(&events),
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        Peer::at(case.addr())
            .exchange(b"GO\n".to_vec(), |peer| {
                reached(case.try_wait(&gate, 1), gate.hits(), 1);
                let got = peer
                    .finish()
                    .expect("finish client peer")
                    .expect("client peer failed");
                assert_eq!(got, want);
                assert_eq!(gate.hits(), 1);
            })
            .expect("spawn admission peer");
    },
        )
    }),
);
    assert!(matches!(events.take().as_slice(), [
        admit::Event::Chunk(len),
        admit::Event::Write(Ok(()), egress::Pending::Present),
        writes @ ..,
    ] if *len != 0 && writes.len() == 4 && writes.iter().all(|event| matches!(event, admit::Event::Write(Ok(()), _)))));
}

#[test]
fn direct_recycles_bodies() {
    let gate = Gate::new();
    let events = Rc::new(Cell::new(Vec::new()));
    let scenario_listener = Listener::new::<8>(Default::default())
        .direct(1)
        .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<0, 0>()));
    let (scenario_application, scenario_wire) = (
        body::Body {
            gate: gate.clone(),
            events: Rc::clone(&events),
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        Peer::at(case.addr())
            .exchange(b"GO\n".to_vec(), |peer| {
                reached(case.try_wait(&gate, 1), gate.hits(), 1);
                let got = peer
                    .finish()
                    .expect("finish client peer")
                    .expect("client peer failed");
                let want: Vec<u8> = [
                    body::FIRST.as_slice(),
                    body::SECOND.as_slice(),
                    body::THIRD.as_slice(),
                ]
                .into_iter()
                .flatten()
                .copied()
                .collect();
                assert_eq!(got, want);
            })
            .expect("peer spawn failed");
    },
        )
    }),
);
    use body::{Event, State};
    let events = events.take();
    assert!(events.iter().all(|event| !matches!(event, Event::Chunk(0))));
    let steps: Vec<_> = events
        .iter()
        .filter(|event| !matches!(event, Event::Chunk(_)))
        .collect();
    assert!(matches!(
        steps.as_slice(),
        [
            Event::Submit(State::First),
            Event::Failed(Some(7), State::First, before, after),
            Event::Write(
                Some(write::HEADER_CAPACITY),
                Ok(())
            ),
            Event::Submit(State::Second),
            Event::Write(
                Some(write::HEADER_CAPACITY),
                Ok(())
            ),
            Event::Submit(State::Third),
            Event::Write(
                Some(write::HEADER_CAPACITY),
                Ok(())
            ),
            Event::Close(State::Done),
        ] if before == after
    ));
}

#[test]
fn changed_body_commits() {
    let gate = Gate::new();
    let commits = Rc::new(Cell::new(0));
    let defers = Rc::new(Cell::new(0));
    let wakes = Rc::new(Cell::new(0));
    let events = Rc::new(Cell::new(Vec::new()));
    let scenario_listener =
        Listener::new::<1>(Default::default())
            .direct(1)
            .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<
                1,
                { 16 * 1024 },
            >()));
    let (scenario_application, scenario_wire) = (
        Wake {
            gate: gate.clone(),
            commits: commits.clone(),
            defers: defers.clone(),
            wakes: wakes.clone(),
            changed: Cell::new(false),
            events: Rc::clone(&events),
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        Peer::at(case.addr())
            .exchange(b"GO\n".to_vec(), |peer| {
                reached(case.try_wait(&gate, 1), gate.hits(), 1);
                assert_eq!(
                    peer.finish()
                        .expect("finish client peer")
                        .expect("client peer failed"),
                    b"ABC"
                );
                assert_eq!(commits.get(), 3);
                assert!(defers.get() >= 1);
                assert!(wakes.get() >= 1);
            })
            .expect("peer spawn failed");
    },
        )
    }),
);
    let events = events.take();
    assert!(
        !events.is_empty()
            && events.iter().all(|event| {
                match event {
                    wake::Event::Chunk(len) => *len != 0,
                    wake::Event::Write(callback, result) => {
                        callback.is_none_or(|state| state == 2)
                            && matches!(result, Ok(()) | Err(write::error::Admission::Deferred(_)))
                    }
                }
            })
    );
}

#[test]
fn bounded_zero_rolls_back() {
    for direct in [1, 0] {
        let gate = Gate::new();
        let attempts = Rc::new(Cell::new(Vec::new()));
        let scenario_listener = Listener::new::<1>(Default::default()).direct(direct);
        let (scenario_application, scenario_wire) = (
            Zero {
                gate: gate.clone(),
                attempts: Rc::clone(&attempts),
            },
            Identity,
        );
        let scenario_runtime = scenario_listener
            .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
            .expect("listener layout");
        scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
            Peer::at(case.addr())
                .exchange(b"GO\n".to_vec(), |peer| {
                    reached(case.try_wait(&gate, 1), gate.hits(), 1);
                    assert_eq!(
                        peer.finish()
                            .expect("finish client peer")
                            .expect("client peer failed"),
                        b"Z"
                    );
                })
                .expect("peer spawn failed");
        },
        )
    }),
);
        let attempts = attempts.take();
        assert!(
            !attempts.is_empty()
                && attempts.chunks(2).all(|events| matches!(events, [
        ZeroEvent::Zero {
            input, before, capacity: Some(write::HEADER_CAPACITY),
            result: Ok(7), allocations: (0, 0),
            remaining, pending: egress::Pending::Absent,
        },
        ZeroEvent::Sent {
            result: Ok(()), allocations: (0, 0),
            remaining: after,
        },
    ] if *input != 0 && *before != 0 && remaining == before && after + 1 == *before))
        );
    }
}

#[test]
fn prefix_waiters_preserve_grants() {
    let seen = Rc::new(Cell::new(Seen::default()));
    let gate = Gate::new();
    let received = Gate::new();
    let scenario_listener = Listener::new::<3>(Default::default())
        .direct(0)
        .stream(dope_net::tcp::StreamConfig {
            send_buffer_size: Some(
                dope_core::io::socket::option::Buffer::try_from(1024_usize).expect("socket buffer"),
            ),
            ..Default::default()
        })
        .egress(dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<
            2,
            { 2 * write::HEADER_CAPACITY as u32 },
        >()));
    let (scenario_application, scenario_wire) = (
        Prefix {
            seen: seen.clone(),
            gate: gate.clone(),
            received: received.clone(),
        },
        Identity,
    );
    let scenario_runtime = scenario_listener
        .runtime::<KeyTag<0>, Bundle<Tcp, Identity, Throughput>>()
        .expect("prefix listener layout");
    scenario_runtime.run(
    <dope_core::driver::route::FrameworkTag<dope_core::driver::route::kind::Any> as dope_core::driver::route::Tag>::ROUTE,
    dope_test::scope::Run::new(|_, session| {
        scenario_listener.run::<KeyTag<0>, _, Bundle<Tcp, Identity, Throughput>, _, _>(
            session, scenario_application, scenario_wire,
            |case| {
        let first = Peer::at(case.addr()).try_connect().expect("first peer");
        first.write_all(b"GO\n").expect("first request");
        reached(case.try_wait(&received, 1), received.hits(), 1);
        let second = Peer::at(case.addr()).try_connect().expect("second peer");
        second.write_all(b"GO\n").expect("second request");
        reached(case.try_wait(&received, 2), received.hits(), 2);
        let third = Peer::at(case.addr()).try_connect().expect("third peer");
        third.write_all(b"GO\n").expect("third request");
        reached(case.try_wait(&received, 3), received.hits(), 3);
        assert_eq!(gate.hits(), 0);
        first.nonblock(true);
        let started = Instant::now();
        let mut remaining = QUEUED_BODY.len();
        let mut bytes = [0; 4096];
        while remaining != 0 {
            assert!(started.elapsed() < GUARD, "body drain timeout");
            let limit = remaining.min(bytes.len());
            match first.read(&mut bytes[..limit]) {
                Ok(0) => panic!("truncated body"),
                Ok(count) => remaining -= count,
                Err(error) => {
                    assert!(
                        matches!(error, peer::Error::Syscall(cause)
                        if cause.is_block() || cause.is_intr()),
                        "body read: {error:?}"
                    );
                    case.try_drive(fibers::Yield::new()).expect("drive body");
                }
            }
        }
        reached(case.try_wait(&gate, 3), gate.hits(), 3);
        first.nonblock(false);
        assert_eq!(Peer::try_read_all(&first).expect("first pair"), b"BC");
        assert!(Peer::try_read_all(&second).expect("cancelled pair").is_empty());
        assert_eq!(Peer::try_read_all(&third).expect("refunded pair"), b"BC");
    },
        )
    }),
);
    let seen = seen.take();
    assert!(seen.chunks.iter().all(|len| *len != 0));
    assert!(matches!(
        seen.admissions.as_slice(),
        [
            (Admission::Committed, egress::Pending::Present)
        ]
    ));
    assert_eq!(
        seen.attempts
            .iter()
            .filter(|attempt| attempt.result.is_ok())
            .count(),
        3
    );
    assert!(seen.attempts.iter().all(|attempt| matches!(
        attempt,
        Attempt {
            state: State::Done,
            allocations: (0, 0),
            result: Ok(()),
        } | Attempt {
            state: State::Queued,
            allocations: (0, 0),
            result: Err(write::error::Admission::Deferred(write::Deferred::Capacity)),
        }
    )));
    assert_eq!(seen.closed, Some(State::Done));
}
