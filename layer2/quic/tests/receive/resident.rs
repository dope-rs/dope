use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, until, wait_for};
use crate::common::suite::peers::packet::recv_open;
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
        detail::{Capacity, Diagnostic, Plan, Slot},
    },
    proto::param,
    runtime::receive,
    wire::{frame, stream::Id},
};
use std::time::Duration;

#[test]
fn shares_one_resident() {
    let code = Some(Code::from_u8(7));
    let data: &[u8] = &[0x0a, 0, 1, bytes::RESIDENT_DATA[0]];
    let credit = bytes::RESIDENT_CREDIT;
    let stop = bytes::RESIDENT_STOP;
    let max = frame::TYPE_MAX_STREAM_DATA;
    let mixed: &[u8] = &[max, 4, 2, 0x0a, 0, 0, max, 0, 2];
    for (prior, frames, stopped, count) in [
        (None, [data, credit], None, 1),
        (None, [credit, data], None, 1),
        (None, [data, stop], code, 1),
        (None, [stop, data], code, 1),
        (Some(credit), [data, credit], None, 1),
        (Some(&[0x0a, 0, 0][..]), [data, stop], code, 1),
        (None, [data, mixed], None, 2),
    ] {
        let params = param::Set::builder()
            .initial_data(4)
            .local_bidi(1)
            .remote_bidi(1)
            .bidi_count(count)
            .try_build()
            .expect("peer streams");
        let mut draft: options::Config = Default::default();
        draft.path.params = params;
        draft.streams.local_bidi = 0;
        draft.streams.local_uni = 0;
        draft.streams.receive_segments = 1;
        relay::Events::try_run::<receive::Copied>(
            Options::try_from(draft).expect("exact resident capacity"),
            Duration::from_secs(5),
            |app, peer, socket, remote, handle, _, bound| {
                let id = Id::new(0).expect("peer stream");
                if let Some(prior) = prior {
                    let packet = peer.packet(prior).expect("first stream half");
                    relay::send(socket, remote, None, &packet).expect("first half");
                    wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                        assert_live(endpoint.connections(step.now()), handle, |conn| {
                            conn.registry().handle(id).is_some()
                        })
                    })
                    .expect("first half published");
                }
                let packet = peer
                    .packet(&frames.concat())
                    .expect("stream and control packet");
                relay::send(socket, remote, None, &packet).expect("both stream halves");
                wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                    assert!(endpoint.handler().received.is_empty());
                    assert!(endpoint.handler().diagnostics.is_none());
                    assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                        let stream = conn
                            .registry()
                            .resolve_bidi(id)
                            .expect("peer bidirectional stream");
                        let Some(bytes) = conn.receiver().recv(stream.receive(), ()) else {
                            return false;
                        };
                        assert_eq!(conn.view().try_stopped(id), Ok(stopped));
                        assert_eq!(bytes, bytes::RESIDENT_DATA);
                        if count == 2 {
                            let other = Id::new(4).expect("send only");
                            assert!(conn.registry().handle(other).is_some());
                        }
                        true
                    })
                })
                .expect("resident receive");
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
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().received.is_empty());
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |conn| {
                    conn.registry().handle(first).is_some()
                })
            })
            .expect("first resident");
            let reset = peer.packet(bytes::RESIDENT_RESET).expect("peer reset");
            relay::send(socket, remote, None, &reset).expect("reset send");
            let mut limit = None;
            loop {
                if let Some(packet) =
                    recv_open(peer, socket, remote, buffer).expect("credit protection")
                {
                    let (number, body) = packet.into_bound();
                    for frame in Frames::new(body.as_slice()) {
                        if let Item::MaxStreamsUni(value) =
                            frame.expect("native stream credit frame")
                        {
                            limit = Some(value);
                        }
                    }
                    let ack = bytes::ack(number.get()).expect("ACK number");
                    let packet = peer.packet(&ack).expect("credit ACK");
                    relay::send(socket, remote, None, &packet).expect("credit ACK send");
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
            until(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().received.is_empty());
                let failure = endpoint.view().get_mut().diagnostics.take()?;
                assert!(matches!(
                    failure,
                    Diagnostic::Plan(Plan::Capacity(Capacity {
                        slot: Slot::Resident,
                        needed: 1,
                        available: 0
                    }))
                ));
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    assert!(conn.registry().handle(id).is_none());
                    while conn.receiver().poll_event().is_some() {}
                });
                Some(())
            })
            .expect("resident capacity");
            let packet = peer.packet(&frames).expect("released resident retry");
            relay::send(socket, remote, None, &packet).expect("resident retry send");
            wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                assert!(endpoint.handler().received.is_empty());
                assert!(endpoint.handler().diagnostics.is_none());
                assert_live(endpoint.connections(step.now()), handle, |mut conn| {
                    let stream = conn
                        .registry()
                        .resolve_recv(id)
                        .expect("new receive stream");
                    let Some(bytes) = conn.receiver().recv(stream, ()) else {
                        return false;
                    };
                    assert_eq!(bytes, bytes::RESIDENT_DATA);
                    true
                })
            })
            .expect("resident retry");
        },
    )
    .expect("event-retained resident");
}
