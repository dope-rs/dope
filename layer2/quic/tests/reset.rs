pub mod common;

use common::{
    peer::{self, Config},
    recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::gso::Events,
    suite::peers::packet::{Error as PeerError, Session},
};
use dope::core::{
    driver::route::Id as RouteId,
    executor::drive::clock::{Bound, Span},
};
use dope_quic::{
    conn::{
        Epoch,
        stream::{Error, Event},
    },
    errors::Code,
    runtime::{endpoint::server, receive},
    wire::{frame, frame::decode::Cursor, packet::cid, stream::Id, varint::VarInt},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

#[test]
fn retains_local_reset() {
    let (signing, public) = peer::raw(0x47).expect("identity");
    let options = Config::default().try_build().expect("server transport");
    let client = dope_quic::config::raw::Identity::client(public).expect("client TLS");
    let local = cid::Id::try_from([0x47; 8]).expect("original CID");
    let mut encoded = Vec::new();
    options
        .params()
        .bind_client(&local)
        .encode(&mut encoded)
        .expect("client parameters");
    let mut peer =
        Session::try_parts(Arc::new(client), local, local, encoded).expect("raw client session");
    let plan = server::Plan::<0, receive::Copied>::new(
        BIND,
        signing.server().expect("server TLS"),
        options,
        ENDPOINT,
    )
    .expect("server plan");
    let socket = Socket::bind(BIND).expect("raw peer socket");
    socket.nonblock(true);
    let settings = DriverEvents::settings(32, plan.as_ref()).expect("native claims");
    let mut teardown = recovery::Teardown::new([RouteId::fixed::<0>()]);
    dope_test::run_with(settings, (), (), &mut teardown, |(), _, core| {
        let mut events = Events::default();
        let endpoint = plan
            .bind(&mut events, core.driver())
            .expect("server endpoint");
        let remote = endpoint.local_addr();
        core.with_quiesce(endpoint, TIMEOUT, |app| {
            let bound: Bound<Span> = Duration::from_secs(5).into();
            let initial = peer.initial().expect("client Initial");
            assert_eq!(
                socket.send_to(&initial, remote).expect("Initial send"),
                initial.len()
            );
            let mut buffer = [0; 2048];
            let finished = loop {
                match socket.recv_from(&mut buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("server handshake");
                        assert_eq!(from, remote);
                        assert!(
                            peer.receive(&mut buffer[..len], &socket, remote, None)
                                .expect("server TLS input")
                                .is_none()
                        );
                        match peer.finish(None) {
                            Ok(finished) => break finished,
                            Err(PeerError::NotDone) => {}
                            Err(error) => panic!("client Finished: {error:?}"),
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("handshake turn");
                let _ = turn.step();
                turn.wait(bound, Duration::from_millis(10))
                    .expect("handshake wait");
            };
            assert_eq!(
                socket.send_to(&finished, remote).expect("Finished send"),
                finished.len()
            );
            let server = loop {
                let mut turn = app.turn(bound).expect("server ready turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(
                        endpoint.handler().transmitted.is_empty(),
                        "{:?}",
                        endpoint.handler().transmitted
                    );
                    if let Some(&handle) = endpoint.handler().established.first() {
                        let (_, _, view) = endpoint.inspect(handle).expect("installed server");
                        if view.is_ready() {
                            let _ = turn.finish().expect("finish ready observation");
                            break handle;
                        }
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("server ready wait");
            };
            let reset = Id::new(0).expect("client bidirectional stream");
            let announce = peer
                .packet(&[frame::TYPE_STREAM_BASE | 3, 0, 0])
                .expect("empty FIN ciphertext");
            assert_eq!(
                socket
                    .send_to(&announce, remote)
                    .expect("stream announcement"),
                announce.len()
            );
            loop {
                let mut turn = app.turn(bound).expect("stream announcement turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let eof = endpoint.with_conn(step.now(), server, |connection| {
                        let conn = connection.expect("server access");
                        let recv = conn
                            .resolve_recv(reset)
                            .expect("announced receive direction");
                        conn.is_recv_eof(recv)
                    });
                    if eof {
                        let _ = turn.finish().expect("finish announcement");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("announcement wait");
            }
            let live = loop {
                let mut turn = app.turn(bound).expect("local reset turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    let live = endpoint.with_conn(step.now(), server, |connection| {
                        let mut conn = connection.expect("server access");
                        let reset = conn.resolve_send(reset).expect("reset send direction");
                        let live = conn.open_uni().expect("independent live stream");
                        conn.send(reset, b"discarded").expect("reset bytes");
                        conn.send(live, b"survives").expect("live bytes");
                        conn.finish(live).expect("live final size");
                        conn.reset(reset, Code::ZERO).expect("local reset");
                        live.id()
                    });
                    let _ = turn.finish().expect("finish local reset");
                    break live;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("local reset wait");
            };
            let mut frames = vec![frame::TYPE_STOP_SENDING, 0];
            frames.extend_from_slice(&[0xff; 8]);
            let stop_packet = peer.packet(&frames).expect("STOP ciphertext");
            assert_eq!(
                socket.send_to(&stop_packet, remote).expect("STOP send"),
                stop_packet.len()
            );
            loop {
                let mut turn = app.turn(bound).expect("STOP before RESET ACK turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(
                        endpoint.handler().transmitted.is_empty(),
                        "{:?}",
                        endpoint.handler().transmitted
                    );
                    if endpoint.handler().streams.iter().any(|(owner, event)| {
                        *owner == server
                            && matches!(event, Event::Stopped { id, error_code }
                            if *id == reset && *error_code == Code::MAX)
                    }) {
                        let _ = turn.finish().expect("finish STOP observation");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("STOP before ACK wait");
            }
            let mut reset_value = None;
            let mut received = [0; 8];
            let mut final_size = None;
            while reset_value.is_none() || final_size != Some(8) || received != *b"survives" {
                match socket.recv_from(&mut buffer) {
                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("RESET and live ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], &socket, remote, None)
                            .expect("server long input")
                        {
                            let packet = peer.open(wire).expect("server application protection");
                            let number = packet.number().get();
                            let mut rest = packet.body();
                            while let Some((&tag, tail)) = rest.split_first() {
                                let mut cursor = Cursor::new(tail);
                                match tag {
                                    frame::TYPE_PADDING
                                    | frame::TYPE_PING
                                    | frame::TYPE_HANDSHAKE_DONE => {}
                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                        let largest = cursor.varint().expect("ACK largest");
                                        cursor.skip().expect("ACK delay");
                                        let count = cursor.varint().expect("ACK count");
                                        let first = cursor.varint().expect("ACK first");
                                        cursor.ranges(count, largest, first).expect("ACK ranges");
                                        if tag == frame::TYPE_ACK_ECN {
                                            for _ in 0..3 {
                                                cursor.skip().expect("ECN count");
                                            }
                                        }
                                    }
                                    frame::TYPE_CRYPTO => {
                                        peer.read_crypto(Epoch::Application, &mut cursor)
                                            .expect("ticket input");
                                    }
                                    frame::TYPE_RESET_STREAM => {
                                        assert_eq!(
                                            cursor.varint().expect("RESET stream").get(),
                                            reset.get()
                                        );
                                        let code = cursor.varint().expect("RESET code").get();
                                        let size = cursor.varint().expect("RESET final size").get();
                                        assert_eq!(code, 0);
                                        if let Some(previous) = reset_value {
                                            assert_eq!(previous, (code, size));
                                        }
                                        reset_value = Some((code, size));
                                    }
                                    0x08..=0x0f => {
                                        assert_eq!(
                                            cursor.varint().expect("live stream").get(),
                                            live.get()
                                        );
                                        let offset = if tag & 4 == 0 {
                                            0
                                        } else {
                                            usize::try_from(
                                                cursor.varint().expect("stream offset").get(),
                                            )
                                            .expect("small live offset")
                                        };
                                        let bytes = if tag & 2 == 0 {
                                            let len = cursor.rest().len();
                                            cursor.bytes(len, len).expect("stream tail")
                                        } else {
                                            let len = cursor.varint().expect("stream length");
                                            cursor.data(len).expect("stream bytes")
                                        };
                                        let end =
                                            offset.checked_add(bytes.len()).expect("stream end");
                                        assert_eq!(b"survives".get(offset..end), Some(bytes));
                                        received
                                            .get_mut(offset..end)
                                            .expect("live range")
                                            .copy_from_slice(bytes);
                                        if tag & 1 != 0 {
                                            assert_eq!(end, 8);
                                            final_size = Some(end);
                                        }
                                    }
                                    frame::TYPE_NEW_CONNECTION_ID => {
                                        cursor.skip().expect("CID sequence");
                                        cursor.skip().expect("retirement floor");
                                        let len = usize::from(
                                            cursor.array::<1>().expect("CID length")[0],
                                        );
                                        cursor.bytes(len, len).expect("CID bytes");
                                        cursor.array::<16>().expect("reset token");
                                    }
                                    frame::TYPE_NEW_TOKEN => {
                                        let len = cursor.varint().expect("token length");
                                        cursor.data(len).expect("token bytes");
                                    }
                                    frame::TYPE_MAX_DATA
                                    | frame::TYPE_MAX_STREAMS_BIDI
                                    | frame::TYPE_MAX_STREAMS_UNI
                                    | frame::TYPE_DATA_BLOCKED
                                    | frame::TYPE_STREAMS_BLOCKED_BIDI
                                    | frame::TYPE_STREAMS_BLOCKED_UNI
                                    | frame::TYPE_RETIRE_CONNECTION_ID => {
                                        cursor.skip().expect("control value");
                                    }
                                    frame::TYPE_MAX_STREAM_DATA
                                    | frame::TYPE_STREAM_DATA_BLOCKED => {
                                        cursor.skip().expect("control stream");
                                        cursor.skip().expect("control limit");
                                    }
                                    value => panic!("unexpected reset frame: {value}"),
                                }
                                rest = cursor.rest();
                            }
                            let mut ack = vec![frame::TYPE_ACK];
                            VarInt::new(number)
                                .expect("observed packet number")
                                .encode(&mut ack)
                                .expect("ACK largest");
                            ack.extend_from_slice(&[0, 0, 0]);
                            let ack = peer.packet(&ack).expect("explicit RESET/live ACK");
                            assert_eq!(socket.send_to(&ack, remote).expect("ACK send"), ack.len());
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("RESET/live turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(
                        endpoint.handler().transmitted.is_empty(),
                        "{:?}",
                        endpoint.handler().transmitted
                    );
                }
                if reset_value.is_some() && final_size == Some(8) && received == *b"survives" {
                    let _ = turn.finish().expect("finish RESET/live");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("RESET/live wait");
            }
            assert_eq!(reset_value.map(|value| value.0), Some(0));
        })
        .expect("session retirement");
        assert!(events.received.is_none(), "{:?}", events.received);
        assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
        assert!(events.rejected.is_none(), "{:?}", events.rejected);
        assert!(events.transmitted.is_empty(), "{:?}", events.transmitted);
        assert!(events.failed.is_none());
    });
    teardown.verify().expect("native retirement");
}

#[test]
fn reset_releases_only_returned_receive_owners() {
    for code in [0x93, 0x91, 0x92] {
        let mut config = Config::new(5, 5, if code == 0x92 { 0 } else { 8 }, 1);
        if code == 0x92 {
            config.local = Some([0, 1]);
        }
        let server_options = config.try_build().expect("server transport");
        let client_options = config.try_build().expect("client transport");
        common::runtime::gso::run(
            server_options,
            client_options,
            Duration::from_secs(5),
            |app, server, client, bound| {
                let stream = loop {
                    let mut turn = app.turn(bound).expect("receive owner send turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let stream = endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                let stream = conn.open_uni().expect("configured send stream");
                                conn.send(stream, if code == 0x92 { b"waste" } else { b"owned" })
                                    .expect("five receive bytes");
                                stream.id()
                            });
                        let _ = turn.finish().expect("finish receive owner send");
                        break stream;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("receive owner send wait");
                };
                loop {
                    let mut turn = app.turn(bound).expect("five bytes admission turn");
                    if let Some((endpoints, _)) = turn.step() {
                        assert!(
                            endpoints.server.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.server.handler().transmitted
                        );
                        let (_, _, view) = endpoints.server.inspect(server).expect("server data");
                        if view.stream_wire_bytes() == 0 {
                            let _ = turn.finish().expect("finish five byte admission");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("five bytes admission wait");
                }
                if code == 0x93 {
                    let credit = loop {
                        let mut turn = app.turn(bound).expect("connection credit return turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let credit =
                                endpoints
                                    .client
                                    .with_conn(step.now(), client, |connection| {
                                        let mut conn = connection.expect("client access");
                                        let recv =
                                            conn.resolve_recv(stream).expect("receive direction");
                                        let (buffer, credit) =
                                            conn.hold(recv).expect("owned batch").into_parts();
                                        assert_eq!(buffer, b"owned");
                                        drop(buffer);
                                        credit.release_conn(&mut conn).detach(&mut conn)
                                    });
                            let _ = turn.finish().expect("finish connection credit return");
                            break credit;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("connection credit return wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("peer RESET turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .server
                                .with_conn(step.now(), server, |connection| {
                                    let mut conn = connection.expect("server access");
                                    let send =
                                        conn.resolve_send(stream).expect("reset send direction");
                                    conn.reset(send, Code::from_u8(code)).expect("peer RESET");
                                });
                            let _ = turn.finish().expect("finish peer RESET");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("peer RESET wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("RESET callback and ACK turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let resets = endpoints
                                .client
                                .handler()
                                .streams
                                .iter()
                                .filter(|(owner, event)| {
                                    *owner == client
                                        && matches!(event, Event::Reset { id, error_code }
                                    if *id == stream && *error_code == Code::from_u8(code))
                                })
                                .count();
                            assert!(resets <= 1);
                            let (_, _, view) =
                                endpoints.server.inspect(server).expect("RESET sender");
                            if resets == 1 && view.unacked(Epoch::Application) == 0 {
                                endpoints
                                    .server
                                    .with_conn(step.now(), server, |connection| {
                                        let mut conn = connection.expect("server access");
                                        assert!(matches!(conn.open_uni(), Err(Error::PeerLimit)));
                                    });
                                let _ = turn.finish().expect("finish held RESET observation");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("RESET callback and ACK wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("local credit return turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    credit
                                        .release(&mut connection.expect("same client access"))
                                        .map_err(|error| error.kind())
                                        .expect("same credit origin");
                                });
                            let _ = turn.finish().expect("finish local credit return");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("local credit return wait");
                    }
                } else if code == 0x91 {
                    let held = loop {
                        let mut turn = app.turn(bound).expect("held receive turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let held =
                                endpoints
                                    .client
                                    .with_conn(step.now(), client, |connection| {
                                        let mut conn = connection.expect("client access");
                                        let recv =
                                            conn.resolve_recv(stream).expect("receive direction");
                                        conn.hold(recv).expect("owned batch").detach(&mut conn)
                                    });
                            let _ = turn.finish().expect("finish held receive");
                            break held;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("held receive wait");
                    };
                    loop {
                        let mut turn = app.turn(bound).expect("peer RESET turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .server
                                .with_conn(step.now(), server, |connection| {
                                    let mut conn = connection.expect("server access");
                                    let send =
                                        conn.resolve_send(stream).expect("reset send direction");
                                    conn.reset(send, Code::from_u8(code)).expect("peer RESET");
                                });
                            let _ = turn.finish().expect("finish peer RESET");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("peer RESET wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("RESET callback and ACK turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            let resets = endpoints
                                .client
                                .handler()
                                .streams
                                .iter()
                                .filter(|(owner, event)| {
                                    *owner == client
                                        && matches!(event, Event::Reset { id, error_code }
                                    if *id == stream && *error_code == Code::from_u8(code))
                                })
                                .count();
                            assert!(resets <= 1);
                            let (_, _, view) =
                                endpoints.server.inspect(server).expect("RESET sender");
                            if resets == 1 && view.unacked(Epoch::Application) == 0 {
                                endpoints
                                    .server
                                    .with_conn(step.now(), server, |connection| {
                                        let mut conn = connection.expect("server access");
                                        assert!(matches!(conn.open_uni(), Err(Error::PeerLimit)));
                                    });
                                let _ = turn.finish().expect("finish held RESET observation");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("RESET callback and ACK wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("late STOP and held return turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("same client access");
                                    let recv =
                                        conn.resolve_recv(stream).expect("reset receive direction");
                                    conn.stop(recv, Code::MAX).expect("late stop after RESET");
                                    let bytes = held
                                        .release(&mut conn)
                                        .map_err(|error| error.kind())
                                        .expect("same held origin");
                                    assert_eq!(bytes, b"owned");
                                });
                            let _ = turn.finish().expect("finish held return");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("held return wait");
                    }
                } else {
                    loop {
                        let mut turn = app.turn(bound).expect("unread RESET turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .server
                                .with_conn(step.now(), server, |connection| {
                                    let mut conn = connection.expect("server access");
                                    let send =
                                        conn.resolve_send(stream).expect("reset send direction");
                                    conn.reset(send, Code::from_u8(code))
                                        .expect("discard unread bytes");
                                });
                            let _ = turn.finish().expect("finish unread RESET");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("unread RESET wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("unread RESET callback turn");
                        if let Some((endpoints, _)) = turn.step() {
                            let resets = endpoints
                                .client
                                .handler()
                                .streams
                                .iter()
                                .filter(|(owner, event)| {
                                    *owner == client
                                        && matches!(event, Event::Reset { id,error_code }
                                    if *id == stream && *error_code == Code::from_u8(code))
                                })
                                .count();
                            assert!(resets <= 1);
                            if resets == 1 {
                                let _ = turn.finish().expect("finish unread RESET observation");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("unread RESET callback wait");
                    }
                }
                let next = loop {
                    let mut turn = app.turn(bound).expect("replacement stream turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        assert!(
                            endpoints.server.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.server.handler().transmitted
                        );
                        assert!(
                            endpoints.client.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.client.handler().transmitted
                        );
                        let next = endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                match conn.open_uni() {
                                    Ok(next) => {
                                        if code != 0x93 {
                                            conn.send(
                                                next,
                                                if code == 0x91 { b"again" } else { b"fresh" },
                                            )
                                            .expect("replacement bytes");
                                            conn.finish(next).expect("replacement FIN");
                                        }
                                        Some(next.id())
                                    }
                                    Err(Error::PeerLimit | Error::Capacity) => None,
                                    Err(error) => panic!("unexpected replacement error: {error:?}"),
                                }
                            });
                        if let Some(next) = next {
                            assert_ne!(next, stream);
                            let _ = turn.finish().expect("finish replacement admission");
                            break next;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("replacement stream wait");
                };
                if code != 0x93 {
                    loop {
                        let mut turn = app.turn(bound).expect("replacement delivery turn");
                        if let Some((endpoints, _)) = turn.step() {
                            let (_, _, view) = endpoints
                                .server
                                .inspect(server)
                                .expect("replacement sender");
                            if view.stream_wire_bytes() == 0 {
                                let _ = turn.finish().expect("finish replacement acknowledgment");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("replacement delivery wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("replacement receive turn");
                        if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("client access");
                                    let recv = conn
                                        .resolve_recv(next)
                                        .expect("replacement receive direction");
                                    let bytes = conn
                                        .hold(recv)
                                        .expect("replacement batch")
                                        .release(&mut conn);
                                    assert_eq!(
                                        bytes.as_slice(),
                                        if code == 0x91 { b"again" } else { b"fresh" }
                                    );
                                    assert!(conn.is_recv_eof(recv));
                                });
                            let _ = turn.finish().expect("finish replacement receive");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("replacement receive wait");
                    }
                }
                loop {
                    let mut turn = app.turn(bound).expect("terminal reset observations");
                    if let Some((endpoints, _)) = turn.step() {
                        assert!(
                            endpoints.server.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.server.handler().transmitted
                        );
                        assert!(
                            endpoints.client.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoints.client.handler().transmitted
                        );
                        let resets = endpoints
                            .client
                            .handler()
                            .streams
                            .iter()
                            .filter(|(owner, event)| {
                                *owner == client
                                    && matches!(event, Event::Reset { id,error_code }
                                if *id == stream && *error_code == Code::from_u8(code))
                            })
                            .count();
                        assert_eq!(resets, 1);
                        let _ = turn.finish().expect("finish terminal observations");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("terminal observation wait");
                }
            },
        )
        .expect("native reset owner");
    }
}
