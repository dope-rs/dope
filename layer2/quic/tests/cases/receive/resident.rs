use crate::common::{
    runtime::relay,
    suite::peers::packet::{
        bytes,
        frames::{Frames, Item},
    },
};
use dope_quic::{
    conn::life::options::{self, Options},
    errors::{
        Code,
        detail::{Diagnostic, Plan, Slot},
    },
    proto::param,
    runtime::receive,
    wire::stream::Id,
};
use dope_test::harness::peer;
use std::time::Duration;

#[test]
fn shares_one_resident() {
    for (control, stopped) in [
        (bytes::RESIDENT_CREDIT, None),
        (bytes::RESIDENT_STOP, Some(Code::from_u8(7))),
    ] {
        let params = param::Set::builder()
            .initial_data(4)
            .local_bidi(1)
            .remote_bidi(1)
            .bidi_count(1)
            .try_build()
            .expect("one peer stream");
        let mut draft: options::Config = Default::default();
        draft.path.params = params;
        draft.streams.local_bidi = 0;
        draft.streams.local_uni = 0;
        draft.streams.receive_segments = 1;
        relay::Events::try_run::<receive::Copied>(
            Options::try_from(draft).expect("one resident slot"),
            Duration::from_secs(5),
            |app, peer, socket, remote, handle, _, bound| {
                let id = Id::new(0).expect("peer stream");
                let mut frames = Vec::from([0x0a, 0, 1, bytes::RESIDENT_DATA[0]]);
                frames.extend_from_slice(control);
                let packet = peer.packet(&frames).expect("stream and control packet");
                relay::send(socket, remote, None, &packet).expect("both stream halves");
                loop {
                    let mut turn = app.turn(bound).expect("resident receive turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        assert!(endpoint.handler().received.is_empty());
                        assert!(endpoint.handler().diagnostics.is_none());
                        let read = endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("same connection");
                            let stream = conn.registry().resolve_bidi(id).expect("peer bidirectional stream");
                            let Some(bytes) = conn.receiver().recv(stream.receive(), ()) else {
                                return false;
                            };
                            assert_eq!(conn.view().try_stopped(id), Ok(stopped));
                            assert_eq!(bytes, bytes::RESIDENT_DATA);
                            true
                        });
                        if read {
                            let _ = turn.finish().expect("finish resident receive");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("resident receive wait");
                }
            },
        )
        .expect("shared stream resident");
    }
}

#[test]
fn waits_for_event_release() {
    let params = param::Set::builder()
        .initial_data(4)
        .stream_uni(1)
        .uni_count(1)
        .try_build()
        .expect("one peer stream");
    let mut draft: options::Config = Default::default();
    draft.path.params = params;
    draft.streams.local_bidi = 0;
    draft.streams.local_uni = 0;
    draft.streams.receive_segments = 1;
    relay::Events::try_run::<receive::Copied>(
        Options::try_from(draft).expect("one resident slot"),
        Duration::from_secs(5),
        |app, peer, socket, remote, handle, buffer, bound| {
            let first = Id::new(2).expect("first peer stream");
            let packet = peer
                .packet(&[0x0a, 2, 1, bytes::RESIDENT_DATA[0]])
                .expect("first stream");
            relay::send(socket, remote, None, &packet).expect("first resident send");
            loop {
                let mut turn = app.turn(bound).expect("first resident turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    let present = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, conn) = conn.expect("same connection");
                        conn.registry().handle(first).is_some()
                    });
                    if present {
                        let _ = turn.finish().expect("finish first resident");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("first resident wait");
            }
            let reset = peer.packet(bytes::RESIDENT_RESET).expect("peer reset");
            relay::send(socket, remote, None, &reset).expect("reset send");
            let mut limit = None;
            loop {
                match socket.recv_from(buffer) {
                    Err(peer::Error::Syscall(error)) if error.is_block() => {}
                    result => {
                        let (len, from) = result.expect("stream credit ciphertext");
                        assert_eq!(from, remote);
                        if let Some(wire) = peer
                            .receive(&mut buffer[..len], socket, remote, None)
                            .expect("credit epoch")
                        {
                            let packet = peer.open(wire).expect("credit protection");
                            let number = packet.number().get();
                            for frame in Frames::new(packet.body()) {
                                if let Item::MaxStreamsUni(value) =
                                    frame.expect("native stream credit frame")
                                {
                                    limit = Some(value);
                                }
                            }
                            let ack = bytes::ack(number).expect("ACK number");
                            let packet = peer.packet(&ack).expect("credit ACK");
                            relay::send(socket, remote, None, &packet).expect("credit ACK send");
                        }
                    }
                }
                let mut turn = app.turn(bound).expect("stream credit turn");
                if let Some((endpoint, _)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    if limit == Some(2) {
                        let _ = turn.finish().expect("finish stream credit");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("stream credit wait");
            }
            let id = Id::new(6).expect("next peer stream");
            let frames = [0x0a, 6, 1, bytes::RESIDENT_DATA[0]];
            let packet = peer.packet(&frames).expect("new stream packet");
            relay::send(socket, remote, None, &packet).expect("new stream send");
            loop {
                let mut turn = app.turn(bound).expect("resident capacity turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    if let Some(failure) = endpoint.view().get_mut().diagnostics.take() {
                        assert!(matches!(
                            failure,
                            Diagnostic::Plan(Plan::Capacity {
                                slot: Slot::Resident,
                                needed: 1,
                                available: 0
                            })
                        ));
                        endpoint.connections(step.now()).run(handle, |conn| {
                            let (_, mut conn) = conn.expect("same connection");
                            assert!(conn.registry().handle(id).is_none());
                            while conn.receiver().poll_event().is_some() {}
                        });
                        let _ = turn.finish().expect("finish resident rejection");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("resident capacity wait");
            }
            let packet = peer.packet(&frames).expect("released resident retry");
            relay::send(socket, remote, None, &packet).expect("resident retry send");
            loop {
                let mut turn = app.turn(bound).expect("resident retry turn");
                if let Some((mut endpoint, step)) = turn.step() {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    let read = endpoint.connections(step.now()).run(handle, |conn| {
                        let (_, mut conn) = conn.expect("same connection");
                        let stream = conn.registry().resolve_recv(id).expect("new receive stream");
                        let Some(bytes) = conn.receiver().recv(stream, ()) else {
                            return false;
                        };
                        assert_eq!(bytes, bytes::RESIDENT_DATA);
                        true
                    });
                    if read {
                        let _ = turn.finish().expect("finish resident retry");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("resident retry wait");
            }
        },
    )
    .expect("event-retained resident");
}
