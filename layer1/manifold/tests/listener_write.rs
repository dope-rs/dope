use dope_core::executor::root::Runner as _;
use dope_core::{Backend, dope_sys::io::socket::accept::Batch as _};
use dope_manifold::network::listener::native::Fixed;
use std::{array, cell::RefCell};
pub mod common;
use dope_test::turn::Reach as _;

use std::{cell::Cell, rc::Rc, time::Instant};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

use common::{
    manifold::listener::{
        coupled::QUEUED_BODY,
        pipeline::{
            admit, body,
            prefix::{Admission, Attempt, Prefix, Seen, State},
            wake::{Wake, Zero},
        },
    },
    scenario::case::Listener,
};
use dope_core::io::socket::option;
use dope_manifold::network::conn::egress::Pending;
use dope_manifold::network::wire::Identity;
use dope_manifold::{app::env::Bundle, network::listener::conn::write, timing::Throughput};
use dope_net::{
    link::egress,
    tcp::{self, Tcp},
};
use dope_test::{
    alloc::Tracker,
    harness::{
        GUARD,
        peer::{self, Peer},
        signals::{Gate, Progress as _},
    },
    turn,
};

#[test]
fn queued_writes_survive() {
    let want = [
        b"first:body;second:owner;third:lease;".as_slice(),
        &admit::FIRST_REPLY,
        &admit::SECOND_REPLY,
    ];
    let gate = Gate::new();
    Listener::new::<64>(Default::default())
        .direct(0)
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(admit::Admit(&gate), Identity, |case| {
            let peer = Peer::at(case.inspect().local_addr())
                .try_connect()
                .expect("connect queued peer");
            peer.write_wait(Some(GUARD)).expect("write timeout");
            peer.write_all(b"GO\n").expect("send request");
            peer.nonblock(true);
            let got = case.drain(&peer);
            case.reach(&gate, 1);
            assert!(got.iter().eq(want.into_iter().flatten()));
            assert_eq!(gate.hits(), 1);
        })
        .expect("listener lifecycle");
}

#[test]
fn direct_recycles_bodies() {
    use common::manifold::root::Until;

    let gate = Gate::new();
    let sent = Gate::new();
    let failure = RefCell::new(None);
    let result = Listener::new::<8>(Default::default())
        .direct(1)
        .egress(egress::Config::shared(egress::Credit::fixed::<0, 0>()))
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            body::Body::<Fixed> {
                gate: gate.clone(),
                sent: sent.clone(),
                first_header: false,
                second: Default::default(),
                failure: &failure,
                _native: Default::default(),
            },
            Identity,
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("start peer");
                peer.write_all(b"GO\n").expect("send request");
                let progress = case.run_turns(
                    GUARD,
                    Until(|| gate.hits() != 0 || failure.borrow().is_some()),
                );
                if failure.borrow().is_some() {
                    return;
                }
                progress.expect("drive close");
                let want = [body::FIRST.as_slice(), body::SECOND, body::THIRD].concat();
                assert_eq!(Peer::try_read_all(&peer).expect("read response"), want);
                assert_eq!(sent.hits(), 3);
            },
        );
    failure
        .into_inner()
        .map_or(Ok(()), Err)
        .expect("direct output");
    result.expect("listener lifecycle");
}

#[test]
fn drains_and_rearms() {
    use common::manifold::{Pattern, listener::trace::Turns, root::Until};
    use dope_manifold::{app::env::quota::Standard, network::listener::native::Ordinary};
    use o3::buffer::storage;
    use std::ops::ControlFlow;

    type Environment = Bundle<Tcp, Identity, Throughput, Throughput, Standard, Ordinary>;
    if Backend::batch().is_none() {
        return;
    }
    let headers: [&[u8]; 3] = [b"first-pair", b"second-pair", b""];
    let expected = array::from_fn::<_, 3, _>(|index| {
        let mut bytes = Pattern(1024 * 1024 + index).bytes();
        bytes.rotate_left(index);
        bytes
    });
    let second = headers
        .into_iter()
        .zip(&expected)
        .rev()
        .map(|(header, bytes)| {
            (
                header,
                storage::Shared::try_copy(bytes).expect("body storage"),
            )
        })
        .collect();
    let closed = Gate::new();
    let sent = Gate::new();
    let failure = RefCell::new(None);
    let result = Listener::new::<2>(Default::default())
        .direct(2)
        .egress(egress::Config::shared(egress::Credit::fixed::<0, 0>()))
        .stream(tcp::StreamConfig {
            send_buffer_size: Some(option::Buffer::try_from(1024_usize).expect("socket buffer")),
            ..Default::default()
        })
        .run::<Environment, _, _, _>(
            body::Body::<Ordinary> {
                gate: closed.clone(),
                sent: sent.clone(),
                first_header: true,
                second: RefCell::new(second),
                failure: &failure,
                _native: Default::default(),
            },
            Identity,
            |case| {
                let address = Peer::at(case.inspect().local_addr());
                let failed = || failure.borrow().is_some();
                let check = |progress: Result<(), _>, step: &str| {
                    if failed() {
                        return ControlFlow::Break(());
                    }
                    progress.expect(step);
                    ControlFlow::Continue(())
                };
                for (count, request) in [(1, b"?"), (2, b"!")] {
                    let idle = address.try_connect().expect("connect abandoned peer");
                    idle.write_all(request).expect("reserve and close");
                    check(
                        case.run_turns(GUARD, Until(|| failed() || closed.hits() >= count)),
                        "abandoned connection closed",
                    )?;
                    assert!(
                        Peer::try_read_all(&idle)
                            .expect("discarded reply")
                            .is_empty()
                    );
                    assert_eq!(sent.hits(), 0);
                }
                let mut peers = [const { None }; 3];
                for (index, slot) in peers.iter_mut().enumerate() {
                    let peer = address.try_connect().expect("connect peer");
                    peer.write_all(b"G").expect("trigger response");
                    if index < 2 {
                        check(
                            case.run_turns(GUARD, Until(|| failed() || sent.hits() > index as u32)),
                            "first write completed",
                        )?;
                    }
                    *slot = Some(peer);
                }
                check(case.run_turns((), Turns(64)), "drive full listener")?;
                assert_eq!((sent.hits(), closed.hits()), (2, 2));
                for index in [0, 2, 1] {
                    if index == 2 {
                        check(
                            case.run_turns(GUARD, Until(|| failed() || sent.hits() >= 5)),
                            "replace first connection",
                        )?;
                        assert_eq!((sent.hits(), closed.hits()), (5, 3));
                    }
                    let peer = peers[index].as_ref().expect("started peer");
                    peer.nonblock(true);
                    let start = Instant::now();
                    let mut got = Vec::new();
                    loop {
                        assert!(start.elapsed() < GUARD, "response timeout");
                        check(case.run_turns((), turn::Step::new()), "drive pending write")?;
                        match peer.read_to_end(&mut got) {
                            Ok(_) => break,
                            Err(peer::Error::Syscall(cause))
                                if cause.is_block() || cause.is_intr() => {}
                            Err(cause) => panic!("read response: {cause:?}"),
                        }
                    }
                    let want = [
                        body::FIRST.as_slice(),
                        headers[index],
                        &expected[index],
                        body::THIRD.as_slice(),
                    ];
                    assert!(
                        got.iter().eq(want.into_iter().flatten()),
                        "response {index}"
                    );
                }
                assert_eq!((sent.hits(), closed.hits()), (9, 5));
                ControlFlow::Continue(())
            },
        );
    failure
        .into_inner()
        .map_or(Ok(()), Err)
        .expect("ordinary output");
    assert!(result.expect("ordinary listener lifecycle").is_continue());
}

#[test]
fn changed_body_commits() {
    let gate = Gate::new();
    Listener::new::<1>(Default::default())
        .direct(1)
        .egress(egress::Config::shared(egress::Credit::fixed::<
            1,
            { write::HEADER_CAPACITY as u32 },
        >()))
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Wake {
                gate: &gate,
                deferred: false,
                woken: false,
            },
            Identity,
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("start peer");
                peer.write_all(b"GO\n").expect("send request");
                case.reach(&gate, 1);
                assert_eq!(Peer::try_read_all(&peer).expect("read response"), b"ABC");
            },
        )
        .expect("listener lifecycle");
}

#[test]
fn bounded_zero_rolls_back() {
    for direct in [1, 0] {
        let gate = Gate::new();
        Listener::new::<1>(Default::default())
            .direct(direct)
            .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(Zero(&gate), Identity, |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_read(GUARD)
                    .expect("start peer");
                peer.write_all(b"GO\n").expect("send request");
                case.reach(&gate, 1);
                assert_eq!(Peer::try_read_all(&peer).expect("read response"), b"Z");
            })
            .expect("listener lifecycle");
    }
}

#[test]
fn waiters_preserve_grants() {
    let seen = Rc::new(Cell::new(Seen::default()));
    let gate = Gate::new();
    let received = Gate::new();
    let setup = Listener::new::<3>(Default::default())
        .direct(0)
        .stream(tcp::StreamConfig {
            send_buffer_size: Some(option::Buffer::try_from(1024_usize).expect("socket buffer")),
            ..Default::default()
        })
        .egress(egress::Config::shared(egress::Credit::fixed::<
            2,
            { 2 * write::HEADER_CAPACITY as u32 },
        >()));
    setup
        .run::<Bundle<Tcp, Identity, Throughput>, _, _, _>(
            Prefix {
                seen: seen.clone(),
                gate: gate.clone(),
                received: received.clone(),
            },
            Identity,
            |case| {
                let address = Peer::at(case.inspect().local_addr());
                let [first, second, third] = [1, 2, 3].map(|count| {
                    let peer = address.try_connect().expect("connect peer");
                    peer.write_all(b"GO\n").expect("send request");
                    case.reach(&received, count);
                    peer
                });
                assert_eq!(gate.hits(), 0);
                first.nonblock(true);
                let started = Instant::now();
                let mut left = QUEUED_BODY.len();
                let mut bytes = [0; 4096];
                while left != 0 {
                    assert!(started.elapsed() < GUARD, "body drain timeout");
                    let limit = left.min(bytes.len());
                    match first.read(&mut bytes[..limit]) {
                        Ok(0) => panic!("truncated body"),
                        Ok(count) => left -= count,
                        Err(error) => {
                            assert!(
                                matches!(error, peer::Error::Syscall(cause)
            if cause.is_block() || cause.is_intr()),
                                "body read: {error:?}"
                            );
                            case.run_turns((), turn::Step::new()).expect("drive body");
                        }
                    }
                }
                case.reach(&gate, 3);
                first.nonblock(false);
                assert_eq!(Peer::try_read_all(&first).expect("first pair"), b"BC");
                assert!(
                    Peer::try_read_all(&second)
                        .expect("cancelled pair")
                        .is_empty()
                );
                assert_eq!(Peer::try_read_all(&third).expect("refunded pair"), b"BC");
            },
        )
        .expect("listener lifecycle");
    let seen = seen.take();
    assert!(seen.chunks.iter().all(|len| *len != 0));
    assert!(matches!(
        seen.admissions.as_slice(),
        [(Admission::Committed, Pending::Present)]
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
