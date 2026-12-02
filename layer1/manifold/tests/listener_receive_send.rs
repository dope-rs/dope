pub mod common;

use common::manifold::listener::reached;

use std::{
    net::Shutdown,
    rc::Rc,
    time::{Duration, Instant},
};

use common::{
    manifold::listener::coupled::{App, BODY_LEN, BorrowedApp, BorrowedWire, DynamicApp, State},
    scenario::case::listener::Listener,
};
use dope_core::io::socket::option;
use dope_manifold::network::connection::egress;
use dope_manifold::network::wire::Identity;
use dope_manifold::{
    app::{env::Bundle, receive},
    timing::Throughput,
};
use dope_net::tcp;
use dope_test::{
    fibers,
    harness::{
        GUARD,
        observe::Trace,
        peer::{self, Peer},
        signals::{Gate, Progress as _},
    },
};

#[test]
fn send_replays_receive() {
    for direct in [0, 1] {
        let setting = option::Buffer::try_from(1024_usize);
        let setting = setting.expect("socket buffer size");
        let opened = Gate::new();
        let first = Gate::new();
        let second = Gate::new();
        let closed = Gate::new();
        let seen = Rc::new(Trace::new());
        let scenario_listener = Listener::<receive::Coupled>::new::<4>(Default::default())
            .direct(direct)
            .egress(dope_net::link::egress::Config::shared(
                dope_net::link::egress::Credit::fixed::<4, { BODY_LEN as u32 }>(),
            ))
            .stream(tcp::StreamConfig {
                send_buffer_size: Some(setting),
                no_delay: Some(option::Switch::On),
                ..Default::default()
            });
        let (scenario_application, scenario_wire) = (
            App {
                state: State::First(
                    match State::try_body().expect("segmented body") {
                        Some(body) => egress::NonEmpty::try_new(body).ok(),
                        None => None,
                    }
                    .expect("nonempty body"),
                ),
                opened: opened.clone(),
                first: first.clone(),
                second: second.clone(),
                closed: closed.clone(),
                seen: seen.clone(),
            },
            Identity,
        );
        scenario_listener.check::<Bundle<tcp::Tcp, Identity, Throughput>, _, _>(
            scenario_application,
            scenario_wire,
            |case| {
                let peer = Peer::at(case.inspect().local_addr())
                    .try_connect()
                    .expect("connect peer");
                peer.set_nodelay(true).expect("peer nodelay");
                peer.write_wait(Some(GUARD)).expect("peer write timeout");
                peer.write_all(b"A").expect("first input");
                reached(
                    dope_test::fibers::TEST.try_wait(case, &first, 1),
                    first.hits(),
                    1,
                );
                peer.write_all(b"B").expect("second input");
                peer.shutdown(Shutdown::Write).expect("peer half-close");
                dope_test::fibers::TEST
                    .try_pause(case, Duration::from_millis(100))
                    .expect("drive pause");
                assert_eq!(
                    &*seen.values().expect("coupled observations"),
                    &[b"A".to_vec()],
                    "a fresh completion overtook the live send owner"
                );
                peer.nonblock(true);
                let started = Instant::now();
                let mut received = 0;
                let mut bytes = [0; 4096];
                loop {
                    assert!(started.elapsed() < GUARD, "peer drain timeout");
                    match peer.read(&mut bytes) {
                        Ok(0) => break,
                        Ok(count) => {
                            assert!(bytes[..count].iter().all(|byte| *byte == 0x5a));
                            received += count;
                        }
                        Err(error) => {
                            assert!(
                                matches!(error, peer::Error::Syscall(error)
                if error.is_block() || error.is_intr()),
                                "read peer: {error:?}"
                            );
                            case.drive(fibers::Yield::new()).expect("drive peer");
                        }
                    }
                }
                assert_eq!(received, BODY_LEN);
                reached(
                    dope_test::fibers::TEST.try_wait(case, &second, 1),
                    second.hits(),
                    1,
                );
                reached(
                    dope_test::fibers::TEST.try_wait(case, &closed, 1),
                    closed.hits(),
                    1,
                );
            },
        );
        assert_eq!(
            (opened.hits(), first.hits(), second.hits(), closed.hits()),
            (1, 1, 1, 1)
        );
        assert_eq!(
            &*seen.values().expect("coupled observations"),
            &[b"A".to_vec(), b"B".to_vec()]
        );
    }
}

#[test]
fn gated_drain_and_independent_receive() {
    for gate in [true, false] {
        receive_gated::<true>(gate);
    }
}

#[test]
fn gated_receive_keeps_send() {
    receive_gated::<false>(true);
}

fn receive_gated<const DRAIN: bool>(gate: bool) {
    let setting = option::Buffer::try_from(1024_usize);
    let setting = setting.expect("socket buffer size");
    let first = Gate::new();
    let prefix = Gate::new();
    let drain = Gate::new();
    let second = Gate::new();
    let closed = Gate::new();
    let seen = Rc::new(Trace::new());
    let scenario_listener = Listener::<receive::Scoped<true>>::new::<4>(Default::default())
        .direct(0)
        .stream(tcp::StreamConfig {
            send_buffer_size: Some(setting),
            no_delay: Some(option::Switch::On),
            ..Default::default()
        });
    let (scenario_application, scenario_wire) = (
        DynamicApp::<DRAIN> {
            gated: gate,
            first: first.clone(),
            prefix: prefix.clone(),
            drained: drain.clone(),
            second: second.clone(),
            closed: closed.clone(),
            seen: seen.clone(),
        },
        Identity,
    );
    scenario_listener.check::<Bundle<tcp::Tcp, Identity, Throughput>, _, _>(
        scenario_application,
        scenario_wire,
        move |case| {
            let peer = Peer::at(case.inspect().local_addr())
                .try_connect()
                .expect("connect peer");
            peer.set_nodelay(true).expect("peer nodelay");
            peer.write_wait(Some(GUARD)).expect("peer write timeout");
            peer.write_all(b"A").expect("first input");
            reached(
                dope_test::fibers::TEST.try_wait(case, &first, 1),
                first.hits(),
                1,
            );
            peer.write_all(b"B").expect("second input");
            reached(
                dope_test::fibers::TEST.try_wait(case, &prefix, 1),
                prefix.hits(),
                1,
            );
            dope_test::fibers::TEST
                .try_pause(case, Duration::from_millis(100))
                .expect("drive pause");
            if !gate {
                reached(
                    dope_test::fibers::TEST.try_wait(case, &second, 1),
                    second.hits(),
                    1,
                );
            }
            assert_eq!(
                &*seen.values().expect("gated observations"),
                &if gate {
                    vec![b"A".to_vec()]
                } else {
                    vec![b"A".to_vec(), b"B".to_vec()]
                }
            );
            assert_eq!(drain.hits(), 0, "prefix progress forged a drain proof");
            peer.nonblock(true);
            let started = Instant::now();
            let mut received = 0;
            let mut bytes = [0; 4096];
            loop {
                assert!(started.elapsed() < GUARD, "peer drain timeout");
                match peer.read(&mut bytes) {
                    Ok(0) => break,
                    Ok(count) => {
                        assert!(bytes[..count].iter().all(|byte| *byte == 0x6b));
                        received += count;
                    }
                    Err(error) => {
                        assert!(
                            matches!(error, peer::Error::Syscall(error)
            if error.is_block() || error.is_intr()),
                            "read peer: {error:?}"
                        );
                        case.drive(fibers::Yield::new()).expect("drive peer");
                    }
                }
            }
            assert_eq!(received, BODY_LEN);
            reached(
                dope_test::fibers::TEST.try_wait(case, &drain, 1),
                drain.hits(),
                1,
            );
            reached(
                dope_test::fibers::TEST.try_wait(case, &second, 1),
                second.hits(),
                1,
            );
            reached(
                dope_test::fibers::TEST.try_wait(case, &closed, 1),
                closed.hits(),
                1,
            );
            assert_eq!(
                &*seen.values().expect("gated observations"),
                &if gate {
                    vec![b"A".to_vec(), b"A".to_vec(), b"B".to_vec()]
                } else {
                    vec![b"A".to_vec(), b"B".to_vec()]
                }
            );
        },
    );
}

#[test]
fn borrowed_reservation_tracks_native_send() {
    let setting = option::Buffer::try_from(1024_usize).expect("socket buffer size");
    let first = Gate::new();
    let second = Gate::new();
    let sent = Gate::new();
    let closed = Gate::new();
    let seen = Rc::new(Trace::new());
    let written = Rc::new(Trace::new());
    let released = Rc::new(Trace::new());
    let reservations = Rc::new(Trace::new());
    let scenario_listener = Listener::<receive::Borrowed>::new::<4>(Default::default())
        .direct(0)
        .stream(tcp::StreamConfig {
            send_buffer_size: Some(setting),
            no_delay: Some(option::Switch::On),
            ..Default::default()
        });
    let (scenario_application, scenario_wire) = (
        BorrowedApp {
            first: first.clone(),
            second: second.clone(),
            sent: sent.clone(),
            closed: closed.clone(),
            seen: Rc::clone(&seen),
            written: Rc::clone(&written),
            released: Rc::clone(&released),
        },
        BorrowedWire(Rc::clone(&reservations)),
    );
    scenario_listener.check::<Bundle<tcp::Tcp, BorrowedWire, Throughput>, _, _>(
        scenario_application,
        scenario_wire,
        |case| {
            let peer = Peer::at(case.inspect().local_addr())
                .try_connect()
                .expect("connect peer");
            peer.set_nodelay(true).expect("peer nodelay");
            peer.write_wait(Some(GUARD)).expect("peer write timeout");
            peer.write_all(b"A").expect("first input");
            reached(
                dope_test::fibers::TEST.try_wait(case, &first, 1),
                first.hits(),
                1,
            );
            assert_eq!(&*written.values().expect("write result"), &[true]);
            dope_test::fibers::TEST
                .try_pause(case, Duration::from_millis(100))
                .expect("drive blocked send");
            peer.write_all(b"B").expect("second input");
            reached(
                dope_test::fibers::TEST.try_wait(case, &second, 1),
                second.hits(),
                1,
            );
            assert_eq!(
                &*reservations.values().expect("receive reservations"),
                &[true, false],
                "native send storage was exposed during its retained flight"
            );
            assert_eq!(sent.hits(), 0, "peer has not drained the output");
            peer.nonblock(true);
            let started = Instant::now();
            let mut received = 0;
            let mut bytes = [0; 4096];
            while received < BODY_LEN {
                assert!(started.elapsed() < GUARD, "peer drain timeout");
                let remaining = bytes.len().min(BODY_LEN - received);
                match peer.read(&mut bytes[..remaining]) {
                    Ok(count) => {
                        assert_ne!(count, 0, "truncated reply");
                        assert!(bytes[..count].iter().all(|byte| *byte == 0x6b));
                        received += count;
                    }
                    Err(error) => {
                        assert!(
                            matches!(error, peer::Error::Syscall(error)
            if error.is_block() || error.is_intr()),
                            "read peer: {error:?}"
                        );
                        case.drive(fibers::Yield::new()).expect("drive peer");
                    }
                }
            }
            reached(
                dope_test::fibers::TEST.try_wait(case, &sent, 1),
                sent.hits(),
                1,
            );
            assert_eq!(
                &*released.values().expect("send release"),
                &[true],
                "only the exact completed payload may release the next input"
            );
            peer.nonblock(false);
            peer.write_all(b"C").expect("completed input");
            peer.shutdown(Shutdown::Write).expect("peer half-close");
            reached(
                dope_test::fibers::TEST.try_wait(case, &closed, 1),
                closed.hits(),
                1,
            );
            peer.nonblock(true);
            let started = Instant::now();
            loop {
                assert!(started.elapsed() < GUARD, "peer EOF timeout");
                match peer.read(&mut bytes) {
                    Ok(count) => {
                        assert_eq!(count, 0, "unexpected reply tail");
                        break;
                    }
                    Err(error) => {
                        assert!(
                            matches!(error, peer::Error::Syscall(error)
            if error.is_block() || error.is_intr()),
                            "read peer EOF: {error:?}"
                        );
                        case.drive(fibers::Yield::new()).expect("drive peer EOF");
                    }
                }
            }
        },
    );
    assert_eq!(&*seen.values().expect("borrowed input"), b"ABC");
    assert_eq!(
        &*reservations.values().expect("receive reservations"),
        &[true, false, true]
    );
}
