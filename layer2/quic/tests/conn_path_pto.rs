use common::peer::Config;
use common::retry;
use dope_quic::wire::frame::decode::Cursor;
use dope_tls::config;
pub mod common;

use common::{
    recovery,
    suite::{
        mux::dispatch::ReplyEvents,
        peers::{
            config::Parameters as _,
            packet::{self, Session, bytes},
        },
    },
};
use dope::{
    core::{driver::route::Id, executor::session},
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{endpoint::server, receive},
    wire::{frame, varint::VarInt},
};
use dope_test::harness::{peer, peer::udp::Socket, scenario::TIMEOUT};
use std::{net::SocketAddr, time::Duration};

#[test]
fn preserves_path_capacity() {
    let params = param::Set::builder()
        .idle_ms(30_000)
        .datagram(Some(65_535))
        .cid_limit(4)
        .initial_data(65_535)
        .stream_uni(65_535)
        .uni_count(1)
        .try_build()
        .expect("original path parameters");
    let normal = Options::builder()
        .params(params)
        .reset(Some([0x51; 32]))
        .try_build()
        .expect("original path options");
    let journal = Options::try_journal()
        .expect("two packet slots")
        .into_builder()
        .reset(Some([0x51; 32]))
        .try_build()
        .expect("spare connection IDs");

    for (options, payload) in [(normal, Some(&[b'p'; 32_768][..])), (journal, None)] {
        let params = options.params().clone();
        let (identity, public) = common::peer::raw(0x39).expect("original path identity");
        let config = config::raw::Identity::client(public).expect("original client TLS");
        let mut peer = Session::try_new(config, &params).expect("original TLS peer");
        let initial = peer.initial().expect("original Initial");
        let plan = server::Plan::<0, receive::Copied>::new(
            retry::BIND,
            identity.server().expect("server TLS"),
            options,
            retry::ENDPOINT,
        )
        .expect("native path server");
        let settings = retry::Events::settings(32, plan.as_ref()).expect("actual endpoint claim");
        let active = Socket::bind(retry::BIND).expect("active peer socket");
        let target =
            Socket::bind(SocketAddr::from(([127, 0, 0, 2], 0))).expect("candidate peer socket");
        active.nonblock(true);
        target.nonblock(true);
        let origin = active.local_addr().expect("active peer address");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let executor = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        executor
            .run(
                (),
                (),
                |(), _, core| {
                    let (endpoint, timeout) = {
                        let timeout = core
                            .driver_ref()
                            .clock()
                            .now()
                            .try_add(Duration::from_secs(2))
                            .expect("native path deadline");
                        let driver = core.driver();
                        let endpoint = plan
                            .bind(ReplyEvents::default(), driver)
                            .expect("installed path server");
                        (endpoint, timeout)
                    };
                    let remote = endpoint.local_addr();
                    session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                        assert_eq!(
                            active.send_to(&initial, remote).expect("Initial send"),
                            initial.len(),
                        );
                        let mut received = Vec::new();
                        let finished = loop {
                            let mut buffer = [0; 2048];
                            let finished = match active.recv_from(&mut buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => None,
                                result => {
                                    let (len, from) = result.expect("native handshake output");
                                    assert_eq!(from, remote);
                                    if let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("native TLS flight")
                                    {
                                        received.push(
                                            peer.open(wire)
                                                .expect("authenticated handshake output")
                                                .number()
                                                .get(),
                                        );
                                    }
                                    match peer.finish(None) {
                                        Err(packet::Error::NotDone) => None,
                                        result => Some(result.expect("client Finished")),
                                    }
                                }
                            };
                            let mut turn = app.turn(()).expect("native handshake turn");
                            if let Some((_root, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "handshake deadline");
                            }
                            if let Some(finished) = finished {
                                let _ = turn.finish().expect("finish handshake turn");
                                break finished;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native handshake wait");
                        };
                        assert_eq!(
                            active.send_to(&finished, remote).expect("Finished send"),
                            finished.len(),
                        );
                        let handle = loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                match active.recv_from(&mut buffer) {
                                    Err(peer::Error::Syscall(error)) if error.is_block() => break,
                                    result => {
                                        let (len, from) = result.expect("native handshake output");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = peer
                                            .receive(&mut buffer[..len], &active, remote, None)
                                            .expect("native TLS flight")
                                        {
                                            received.push(
                                                peer.open(wire)
                                                    .expect("authenticated handshake output")
                                                    .number()
                                                    .get(),
                                            );
                                        }
                                    }
                                }
                            }
                            let mut turn = app.turn(()).expect("native establishment turn");
                            let handle = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "establishment deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.handler().ready
                            } else {
                                None
                            };
                            if let Some(handle) = handle
                                && !received.is_empty()
                            {
                                let _ = turn.finish().expect("finish establishment turn");
                                break handle;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native establishment wait");
                        };

                        let mut prior = received
                            .iter()
                            .copied()
                            .max()
                            .expect("received Application packet number");
                        let mut frames = Vec::new();
                        for number in received {
                            frames.push(frame::TYPE_ACK);
                            VarInt::new(number)
                                .expect("received packet number")
                                .encode(&mut frames)
                                .expect("ACK largest");
                            frames.extend_from_slice(&[0, 0, 0]);
                        }
                        let ack = peer.packet(&frames).expect("setup ACK packet");
                        assert_eq!(
                            active.send_to(&ack, remote).expect("setup ACK send"),
                            ack.len(),
                        );
                        loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(peer::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native setup output"),
                                };
                                assert_eq!(from, remote);
                                if let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native setup packet")
                                {
                                    let opened =
                                        peer.open(wire).expect("authenticated setup output");
                                    let number = opened.number().get();
                                    prior = prior.max(number);
                                    let mut ack = vec![frame::TYPE_ACK];
                                    VarInt::new(number)
                                        .expect("received packet number")
                                        .encode(&mut ack)
                                        .expect("ACK largest");
                                    ack.extend_from_slice(&[0, 0, 0]);
                                    let wire = peer.packet(&ack).expect("setup ACK packet");
                                    assert_eq!(
                                        active.send_to(&wire, remote).expect("setup ACK send"),
                                        wire.len(),
                                    );
                                }
                            }
                            let mut turn = app.turn(()).expect("native setup settlement");
                            let settled = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "setup ACK deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                endpoint.with_conn(now, handle, |conn| {
                                    let conn = conn.expect("same live connection");
                                    let view = conn.view();
                                    view.unacked(Epoch::Initial) == 0
                                        && view.unacked(Epoch::Handshake) == 0
                                        && view.unacked(Epoch::Application) == 0
                                })
                            } else {
                                false
                            };
                            if settled {
                                let _ = turn.finish().expect("finish setup settlement");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native setup wait");
                        }

                        let stream = loop {
                            let mut turn = app.turn(()).expect("native application turn");
                            let opened = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "application admission deadline");
                                Some(endpoint.with_conn(now, handle, |conn| {
                                    let mut conn = conn.expect("same live connection");
                                    match payload {
                                        Some(bytes) => {
                                            let stream = conn.open_uni().expect("stream credit");
                                            conn.send(stream, bytes).expect("stream payload");
                                            conn.finish(stream).expect("stream FIN");
                                            Some(stream.id())
                                        }
                                        None => {
                                            conn.try_datagram(vec![0x31; 1_150])
                                                .expect("active datagram");
                                            None
                                        }
                                    }
                                }))
                            } else {
                                None
                            };
                            if let Some(stream) = opened {
                                let _ = turn.finish().expect("finish application admission");
                                break stream;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native application wait");
                        };

                        let mut held = Vec::new();
                        let (due, mtu) = loop {
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(peer::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native active output"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native active packet")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("authenticated active output");
                                let number = opened.number().get();
                                let body = opened.body();
                                if number <= prior || held.contains(&number) {
                                    continue;
                                }
                                let mut rest = body;
                                let mut record = None;
                                let mut datagram = None;
                                while let Some((&tag, tail)) = rest.split_first() {
                                    let mut cursor = Cursor::new(tail);
                                    match tag {
                                        frame::TYPE_PADDING => {}
                                        frame::TYPE_PING | frame::TYPE_HANDSHAKE_DONE => {
                                            record = Some(number);
                                        }
                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                            let largest = cursor.varint().expect("ACK largest");
                                            cursor.skip().expect("ACK delay");
                                            let count = cursor.varint().expect("ACK count");
                                            let first = cursor.varint().expect("ACK first");
                                            cursor
                                                .ranges(count, largest, first)
                                                .expect("ACK ranges");
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ACK ECN");
                                                }
                                            }
                                        }
                                        frame::TYPE_CRYPTO => {
                                            cursor.skip().expect("CRYPTO offset");
                                            let len = cursor.varint().expect("CRYPTO length");
                                            cursor.data(len).expect("CRYPTO bytes");
                                            record = Some(number);
                                        }
                                        frame::TYPE_NEW_TOKEN => {
                                            let len = cursor.varint().expect("token length");
                                            cursor.data(len).expect("token bytes");
                                            record = Some(number);
                                        }
                                        frame::TYPE_NEW_CONNECTION_ID => {
                                            cursor.skip().expect("CID sequence");
                                            cursor.skip().expect("CID retirement");
                                            let len = usize::from(
                                                cursor.array::<1>().expect("CID length")[0],
                                            );
                                            cursor.bytes(len, len).expect("CID bytes");
                                            cursor.array::<16>().expect("CID reset token");
                                            record = Some(number);
                                        }
                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                            cursor.skip().expect("retired CID");
                                            record = Some(number);
                                        }
                                        0x08..=0x0f => {
                                            let id = cursor.varint().expect("STREAM identity");
                                            assert_eq!(stream.map(|id| id.get()), Some(id.get()));
                                            if tag & 4 != 0 {
                                                cursor.skip().expect("STREAM offset");
                                            }
                                            if tag & 2 != 0 {
                                                let len = cursor.varint().expect("STREAM length");
                                                cursor.data(len).expect("STREAM bytes");
                                            }
                                            record = Some(number);
                                            if tag & 2 == 0 {
                                                break;
                                            }
                                        }
                                        0x30 | 0x31 => {
                                            let data = if tag == 0x31 {
                                                let len = cursor.varint().expect("DATAGRAM length");
                                                cursor.data(len).expect("DATAGRAM body")
                                            } else {
                                                cursor.rest()
                                            };
                                            assert_eq!(data, &[0x31; 1_150]);
                                            record = Some(number);
                                            datagram = Some(number);
                                            if tag == 0x30 {
                                                break;
                                            }
                                        }
                                        value => assert_eq!(
                                            value,
                                            frame::TYPE_PADDING,
                                            "unexpected active frame"
                                        ),
                                    }
                                    rest = cursor.rest();
                                }
                                if stream.is_some() && record.is_some() || datagram.is_some() {
                                    held.push(number);
                                } else if record.is_some() {
                                    let mut ack = vec![frame::TYPE_ACK];
                                    VarInt::new(number)
                                        .expect("received packet number")
                                        .encode(&mut ack)
                                        .expect("ACK largest");
                                    ack.extend_from_slice(&[0, 0, 0]);
                                    let wire = peer.packet(&ack).expect("remaining setup ACK");
                                    assert_eq!(
                                        active
                                            .send_to(&wire, remote)
                                            .expect("remaining setup ACK send"),
                                        wire.len(),
                                    );
                                }
                            }
                            let mut turn = app.turn(()).expect("native active flight");
                            let state = if let Some((mut endpoint, step)) = turn.step() {
                                let now = step.now();
                                assert!(!timeout.is_due(now), "active flight deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                Some(endpoint.with_conn(now, handle, |conn| {
                                    let conn = conn.expect("same live connection");
                                    let view = conn.view();
                                    (
                                        now.into_raw(),
                                        view.in_flight(),
                                        view.window(),
                                        view.mtu() as usize,
                                        view.unacked(Epoch::Application) as usize,
                                        view.next_timer(),
                                    )
                                }))
                            } else {
                                None
                            };
                            if let Some((now, flight, window, mtu, unacked, timer)) = state {
                                let blocked = match stream {
                                    Some(_) => flight <= window && window - flight < mtu as u64,
                                    None => unacked == 1 && held.len() == 1,
                                };
                                if blocked && held.len() == unacked {
                                    let due = timer.expect("original active PTO");
                                    assert!(now < due && due < now + Duration::from_secs(30));
                                    let _ = turn.finish().expect("finish active flight turn");
                                    break (due, mtu);
                                }
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native active-flight wait");
                        };

                        let mut request = vec![frame::TYPE_PADDING; mtu];
                        request[0] = frame::TYPE_PATH_CHALLENGE;
                        request[1..9].copy_from_slice(b"pto-path");
                        let mut previous = None;
                        for (socket, request) in [
                            (&active, bytes::notice(65, 0).expect("spare CID")),
                            (&target, request),
                        ] {
                            let request = peer.packet(&request).expect("path input");
                            assert!(request.len() * 3 >= mtu || previous.is_none());
                            assert_eq!(
                                socket.send_to(&request, remote).expect("path input send"),
                                request.len(),
                            );
                            let mut acked = None;
                            loop {
                                for _ in 0..32 {
                                    let mut buffer = [0; 2048];
                                    let (len, from) = match active.recv_from(&mut buffer) {
                                        Err(peer::Error::Syscall(error)) if error.is_block() => {
                                            break;
                                        }
                                        result => result.expect("active ACK packet"),
                                    };
                                    assert_eq!(from, remote);
                                    let Some(wire) = peer
                                        .receive(&mut buffer[..len], &active, remote, None)
                                        .expect("active ACK input")
                                    else {
                                        continue;
                                    };
                                    let opened = peer.open(wire).expect("authenticated active ACK");
                                    let (&tag, tail) =
                                        opened.body().split_first().expect("ACK frame");
                                    assert!(matches!(tag, frame::TYPE_ACK | frame::TYPE_ACK_ECN));
                                    let mut cursor = Cursor::new(tail);
                                    let largest = cursor.varint().expect("ACK largest");
                                    cursor.skip().expect("ACK delay");
                                    let count = cursor.varint().expect("ACK count");
                                    let first = cursor.varint().expect("ACK first range");
                                    cursor.ranges(count, largest, first).expect("ACK ranges");
                                    if tag == frame::TYPE_ACK_ECN {
                                        for _ in 0..3 {
                                            cursor.skip().expect("ACK ECN");
                                        }
                                    }
                                    assert!(
                                        cursor
                                            .rest()
                                            .iter()
                                            .all(|byte| *byte == frame::TYPE_PADDING)
                                    );
                                    if previous.is_none_or(|number| largest.get() == number + 1) {
                                        acked = Some(largest.get());
                                    }
                                }
                                let mut turn = app.turn(()).expect("native path admission turn");
                                let settled = if let Some((mut endpoint, step)) = turn.step() {
                                    let now = step.now();
                                    assert!(!timeout.is_due(now), "path admission deadline");
                                    assert!(
                                        now.into_raw() < due,
                                        "path input precedes the existing PTO"
                                    );
                                    assert!(endpoint.handler().errors.is_empty());
                                    if acked.is_some() {
                                        endpoint.with_conn(now, handle, |conn| {
                                            let conn = conn.expect("same live connection");
                                            let view = conn.view();
                                            assert_eq!(view.next_timer(), Some(due));
                                            match stream {
                                                Some(_) => {
                                                    let flight = view.in_flight();
                                                    let window = view.window();
                                                    assert!(
                                                        flight <= window
                                                            && window - flight < mtu as u64
                                                    );
                                                }
                                                None => {
                                                    assert_eq!(view.unacked(Epoch::Application), 1)
                                                }
                                            }
                                        });
                                        stream.is_some()
                                            || endpoint
                                                .deadline(now)
                                                .is_none_or(|at| at > now.into_raw())
                                    } else {
                                        false
                                    }
                                } else {
                                    false
                                };
                                let mut buffer = [0; 2048];
                                assert!(
                                    matches!(target.recv_from(&mut buffer),
                                        Err(peer::Error::Syscall(error)) if error.is_block()),
                                    "blocked candidate response remains unpublished",
                                );
                                if settled {
                                    let _ = turn.finish().expect("finish path admission turn");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native path admission wait");
                            }
                            previous = acked;
                        }

                        let probe = loop {
                            let mut probe = None;
                            for _ in 0..32 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match active.recv_from(&mut buffer) {
                                    Err(peer::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native active PTO output"),
                                };
                                assert_eq!(from, remote);
                                let Some(wire) = peer
                                    .receive(&mut buffer[..len], &active, remote, None)
                                    .expect("native PTO packet")
                                else {
                                    continue;
                                };
                                let opened = peer.open(wire).expect("open PTO packet");
                                let number = opened.number().get();
                                let body = opened.body();
                                if held.contains(&number) {
                                    continue;
                                }
                                let mut rest = body;
                                while let Some((&tag, tail)) = rest.split_first() {
                                    let mut cursor = Cursor::new(tail);
                                    match tag {
                                        frame::TYPE_PADDING | frame::TYPE_HANDSHAKE_DONE => {}
                                        frame::TYPE_PING => probe = Some(number),
                                        frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                            let largest = cursor.varint().expect("ACK largest");
                                            cursor.skip().expect("ACK delay");
                                            let count = cursor.varint().expect("ACK count");
                                            let first = cursor.varint().expect("ACK first");
                                            cursor
                                                .ranges(count, largest, first)
                                                .expect("ACK ranges");
                                            if tag == frame::TYPE_ACK_ECN {
                                                for _ in 0..3 {
                                                    cursor.skip().expect("ACK ECN");
                                                }
                                            }
                                        }
                                        frame::TYPE_CRYPTO => {
                                            cursor.skip().expect("CRYPTO offset");
                                            let len = cursor.varint().expect("CRYPTO length");
                                            cursor.data(len).expect("CRYPTO bytes");
                                        }
                                        frame::TYPE_NEW_TOKEN => {
                                            let len = cursor.varint().expect("token length");
                                            cursor.data(len).expect("token bytes");
                                        }
                                        frame::TYPE_NEW_CONNECTION_ID => {
                                            cursor.skip().expect("CID sequence");
                                            cursor.skip().expect("CID retirement");
                                            let len = usize::from(
                                                cursor.array::<1>().expect("CID length")[0],
                                            );
                                            cursor.bytes(len, len).expect("CID bytes");
                                            cursor.array::<16>().expect("CID reset token");
                                        }
                                        frame::TYPE_RETIRE_CONNECTION_ID => {
                                            cursor.skip().expect("retired CID");
                                        }
                                        0x08..=0x0f => {
                                            let id = cursor.varint().expect("STREAM identity");
                                            if tag & 4 != 0 {
                                                cursor.skip().expect("STREAM offset");
                                            }
                                            let data = if tag & 2 != 0 {
                                                let len = cursor.varint().expect("STREAM length");
                                                cursor.data(len).expect("STREAM bytes")
                                            } else {
                                                cursor.rest()
                                            };
                                            if stream.is_some_and(|stream| stream.get() == id.get())
                                                && !data.is_empty()
                                            {
                                                probe = Some(number);
                                            }
                                            if tag & 2 == 0 {
                                                break;
                                            }
                                        }
                                        value => assert_eq!(
                                            value,
                                            frame::TYPE_PADDING,
                                            "unexpected PTO frame"
                                        ),
                                    }
                                    rest = cursor.rest();
                                }
                            }
                            let mut turn = app.turn(()).expect("native recovery turn");
                            let now = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "native PTO deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                Some(step.now().into_raw())
                            } else {
                                None
                            };
                            if let (Some(number), Some(now)) = (probe, now) {
                                assert!(now >= due, "native timer emits the active probe");
                                let _ = turn.finish().expect("finish active PTO turn");
                                break number;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native recovery wait");
                        };

                        if stream.is_none() {
                            let mut ack = Vec::new();
                            for number in [held[0], probe] {
                                ack.push(frame::TYPE_ACK);
                                VarInt::new(number)
                                    .expect("received packet number")
                                    .encode(&mut ack)
                                    .expect("ACK largest");
                                ack.extend_from_slice(&[0, 0, 0]);
                            }
                            let wire = peer.packet(&ack).expect("capacity-restoring ACKs");
                            assert_eq!(
                                active
                                    .send_to(&wire, remote)
                                    .expect("capacity-restoring ACK send"),
                                wire.len(),
                            );
                            loop {
                                let mut buffer = [0; 2048];
                                let response = match target.recv_from(&mut buffer) {
                                    Err(peer::Error::Syscall(error)) if error.is_block() => None,
                                    result => {
                                        let (len, from) = result.expect("native resumed response");
                                        assert_eq!(from, remote);
                                        let wire = peer
                                            .receive(&mut buffer[..len], &target, remote, None)
                                            .expect("native candidate packet")
                                            .expect("Application candidate packet");
                                        let opened = peer
                                            .open(wire)
                                            .expect("authenticated candidate response");
                                        let number = opened.number().get();
                                        let body = opened.body();
                                        let (&tag, tail) =
                                            body.split_first().expect("response frame");
                                        assert_eq!(tag, frame::TYPE_PATH_RESPONSE);
                                        let mut cursor = Cursor::new(tail);
                                        assert_eq!(
                                            cursor.array::<8>().expect("original response token"),
                                            b"pto-path"
                                        );
                                        assert!(
                                            cursor
                                                .rest()
                                                .iter()
                                                .all(|byte| *byte == frame::TYPE_PADDING)
                                        );
                                        Some(number)
                                    }
                                };
                                let mut turn = app.turn(()).expect("native resumed candidate");
                                if let Some((endpoint, step)) = turn.step() {
                                    assert!(
                                        !timeout.is_due(step.now()),
                                        "candidate resumption deadline"
                                    );
                                    assert!(endpoint.handler().errors.is_empty());
                                }
                                if response.is_some() {
                                    let _ = turn.finish().expect("finish resumed response turn");
                                    break;
                                }
                                turn.wait((), Duration::from_millis(10))
                                    .expect("native response wait");
                            }
                        }
                        loop {
                            let mut turn = app.turn(()).expect("native final observation");
                            let observed = if let Some((endpoint, step)) = turn.step() {
                                assert!(!timeout.is_due(step.now()), "final observation deadline");
                                assert!(endpoint.handler().errors.is_empty());
                                let (_, _, view) =
                                    endpoint.inspect(handle).expect("same live connection");
                                assert_eq!(view.peer_address(), Some(origin));
                                true
                            } else {
                                false
                            };
                            if observed {
                                let _ = turn.finish().expect("finish native observation");
                                break;
                            }
                            turn.wait((), Duration::from_millis(10))
                                .expect("native observation wait");
                        }
                        stop.fire().expect("shutdown");
                        app.run(TIMEOUT).map(|_| ())
                    })
                    .expect("native session retirement")
                    .expect("native recovery application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("native driver retirement");
        teardown.verify().expect("path completion and cancellation");
    }
}

#[test]
fn manual_token_lifetime() {
    use common::runtime::relay;
    use dope_quic::conn::wire::path::probe;

    const PENDING: [u8; 8] = *b"pending!";
    const CANCELED: [u8; 8] = *b"cancel!!";
    const RESPONDED: [u8; 8] = *b"reply!!!";
    let options = Config::default()
        .try_build()
        .expect("manual probe transport");
    relay::Events::try_run(
        options,
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            for token in [CANCELED, RESPONDED] {
                loop {
                    let mut turn = app.turn(bound).expect("manual admission turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        if !endpoint.handler().received.is_empty()
                            || endpoint.handler().socket_failures.is_some()
                        {
                            return;
                        }
                        endpoint.with_conn(step.now(), handle, |conn| {
                            let mut conn = conn.expect("same manual probe owner");
                            if token == CANCELED {
                                conn.try_probe(PENDING).expect("unpublished manual token");
                                conn.cancel_probe(PENDING);
                                conn.try_probe(PENDING)
                                    .expect("unpublished token reclaimed");
                                conn.cancel_probe(PENDING);
                            }
                            conn.try_probe(token).expect("manual token admission");
                        });
                        let _ = turn.finish().expect("publish manual challenge");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("manual admission wait");
                }

                let number = loop {
                    let mut nonce = None;
                    for _ in 0..32 {
                        let (len, from) = match socket.recv_from(buffer) {
                            Err(peer::Error::Syscall(error)) if error.is_block() => break,
                            result => result.expect("native manual output"),
                        };
                        assert_eq!(from, remote);
                        let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("native manual input")
                        else {
                            continue;
                        };
                        let opened = peer.open(wire).expect("authenticated manual output");
                        let number = opened.number().get();
                        let mut elicits = false;
                        let mut rest = opened.body();
                        while let Some((&tag, tail)) = rest.split_first() {
                            let mut cursor = Cursor::new(tail);
                            match tag {
                                frame::TYPE_PADDING => {}
                                frame::TYPE_PING | frame::TYPE_HANDSHAKE_DONE => elicits = true,
                                frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                    let largest = cursor.varint().expect("ACK largest");
                                    cursor.skip().expect("ACK delay");
                                    let count = cursor.varint().expect("ACK count");
                                    let first = cursor.varint().expect("ACK first");
                                    cursor.ranges(count, largest, first).expect("ACK ranges");
                                    if tag == frame::TYPE_ACK_ECN {
                                        for _ in 0..3 {
                                            cursor.skip().expect("ACK ECN");
                                        }
                                    }
                                }
                                frame::TYPE_CRYPTO => {
                                    elicits = true;
                                    peer.read_crypto(Epoch::Application, &mut cursor)
                                        .expect("post-handshake CRYPTO");
                                }
                                frame::TYPE_NEW_TOKEN => {
                                    elicits = true;
                                    let len = cursor.varint().expect("token length");
                                    cursor.data(len).expect("token bytes");
                                }
                                frame::TYPE_NEW_CONNECTION_ID => {
                                    elicits = true;
                                    cursor.skip().expect("CID sequence");
                                    cursor.skip().expect("CID floor");
                                    let len =
                                        usize::from(cursor.array::<1>().expect("CID length")[0]);
                                    cursor.bytes(len, len).expect("CID bytes");
                                    cursor.array::<16>().expect("reset token");
                                }
                                frame::TYPE_RETIRE_CONNECTION_ID => {
                                    elicits = true;
                                    cursor.skip().expect("retired CID");
                                }
                                frame::TYPE_PATH_CHALLENGE | frame::TYPE_PATH_RESPONSE => {
                                    elicits = true;
                                    let data = cursor.array::<8>().expect("path token");
                                    if tag == frame::TYPE_PATH_CHALLENGE {
                                        assert_ne!(data, &PENDING, "canceled before publication");
                                        if data == &token {
                                            nonce = Some(number);
                                        }
                                    }
                                }
                                value => panic!("unexpected manual frame {value:#x}"),
                            }
                            rest = cursor.rest();
                        }
                        if nonce.is_some() {
                            break;
                        }
                        if elicits {
                            let largest = VarInt::try_from(number).expect("received packet number");
                            let packed = largest.pack();
                            let width = packed.as_ref().len();
                            let mut ack = [0; 12];
                            ack[0] = frame::TYPE_ACK;
                            ack[1..1 + width].copy_from_slice(packed.as_ref());
                            let wire = peer.packet(&ack[..width + 4]).expect("setup ACK");
                            relay::send(socket, remote, None, &wire).expect("setup ACK send");
                        }
                    }
                    if let Some(nonce) = nonce {
                        break nonce;
                    }
                    let mut turn = app.turn(bound).expect("manual publication turn");
                    if let Some((endpoint, _)) = turn.step() {
                        if !endpoint.handler().received.is_empty()
                            || endpoint.handler().socket_failures.is_some()
                        {
                            return;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("manual publication wait");
                };

                loop {
                    let mut turn = app.turn(bound).expect("published token turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        if !endpoint.handler().received.is_empty()
                            || endpoint.handler().socket_failures.is_some()
                        {
                            return;
                        }
                        endpoint.with_conn(step.now(), handle, |conn| {
                            let mut conn = conn.expect("published token owner");
                            assert_eq!(
                                conn.try_probe(token),
                                Err(probe::Error::Duplicate { data: token }),
                            );
                            if token == CANCELED {
                                conn.cancel_probe(token);
                                conn.try_probe(token).expect("published token reclaimed");
                                conn.cancel_probe(token);
                            }
                        });
                        let _ = turn.finish().expect("finish published token");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("published token wait");
                }

                let mut reply = [0; 21];
                let start = if token == RESPONDED {
                    reply[0] = frame::TYPE_PATH_RESPONSE;
                    reply[1..9].copy_from_slice(&token);
                    9
                } else {
                    0
                };
                let largest = VarInt::try_from(number).expect("observed challenge number");
                let packed = largest.pack();
                let width = packed.as_ref().len();
                reply[start] = frame::TYPE_ACK;
                reply[start + 1..start + 1 + width].copy_from_slice(packed.as_ref());
                let wire = peer
                    .packet(&reply[..start + width + 4])
                    .expect("manual reply packet");
                relay::send(socket, remote, None, &wire).expect("manual reply send");

                if token == RESPONDED {
                    loop {
                        let mut turn = app.turn(bound).expect("manual response turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            if !endpoint.handler().received.is_empty()
                                || endpoint.handler().socket_failures.is_some()
                            {
                                return;
                            }
                            let released = endpoint.with_conn(step.now(), handle, |conn| {
                                let mut conn = conn.expect("response token owner");
                                let result = conn.try_probe(token);
                                if result.is_ok() {
                                    conn.cancel_probe(token);
                                    true
                                } else {
                                    assert_eq!(
                                        result,
                                        Err(probe::Error::Duplicate { data: token }),
                                    );
                                    false
                                }
                            });
                            if released {
                                let _ = turn.finish().expect("finish response token");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("manual response wait");
                    }
                }
            }
        },
        |result| {
            result
                .expect("native driver creation and retirement")
                .expect("endpoint setup")
                .expect("session retirement")
        },
    )
    .expect("manual publication, response, cancellation and retirement");
}
