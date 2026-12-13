use crate::common::{
    peer::udp,
    protocol, recovery,
    retry::{BIND, Events},
    suite::{
        mux::dispatch::{Defer, Deferrals},
        peers::{
            cid,
            packet::{
                self, bytes,
                frames::{Frames, Item},
            },
        },
    },
};
use dope::core::{driver::route::Id, executor::session::PROPAGATE, io::datagram::payload::Len};
use dope_quic::{
    conn::{Epoch, life::options::Options, stream::Event},
    errors::Code,
    proto::param,
    runtime::{endpoint::server, receive},
    wire::stream,
};
use dope_test::harness::{observe::VecCellExt as _, peer::udp::Socket, scenario::TIMEOUT};
use std::rc::Rc;

#[test]
fn deferred_events() {
    for batched in [false, true] {
        let (keys, streams, datagram) = if batched {
            (protocol::configs::<0x3b, 8>(), 512, Some(1200))
        } else {
            (protocol::configs::<0x3a, 8>(), 3, None)
        };
        let (client, server, _) = keys.expect("TLS");
        let params = param::Set::builder()
            .idle_ms(30_000)
            .initial_data(1 << 20)
            .local_bidi(1 << 20)
            .remote_bidi(1 << 20)
            .bidi_count(streams)
            .datagram(datagram)
            .try_build()
            .expect("parameters");
        let mut peer = packet::Session::try_new(client, &params).expect("wire client");
        let initial = peer.initial().expect("Initial");
        let plan = server::Plan::<0, receive::Copied>::new(
            BIND,
            server,
            Options::try_from(params).expect("options"),
            protocol::DISPATCH,
        )
        .expect("server");
        let settings =
            Events::layout::<true>(32, Len::fixed::<2048>(), plan.as_ref()).expect("settings");
        let socket = Socket::bind(BIND).expect("peer socket");
        socket.nonblock(true);
        recovery::Teardown::new([Id::fixed::<0>()])
            .try_drive(settings, |core, stop, [d0], seeds| {
                let deadline = core
                    .driver_ref()
                    .clock()
                    .now()
                    .try_add(TIMEOUT)
                    .expect("deadline");
                let defer = Defer::default();
                let state = Rc::clone(&defer.state);
                let endpoint = plan
                    .bind(defer, core.driver(), seeds.0, d0)
                    .expect("install");
                let remote = endpoint.local_addr();
                PROPAGATE
                    .run(core, endpoint, TIMEOUT, |app| {
                        let _ = cid::handshake(app, &mut peer, &socket, remote, &initial, deadline)
                            .expect("peer exchange");
                        while state.established.is_empty() {
                            cid::advance(app, deadline).expect("peer exchange");
                        }
                        if !batched {
                            let [handle] = <[_; 1]>::try_from(state.established.take())
                                .expect("one established connection");
                            let batch = [0x0b, 4, 1, b'a', 0x0b, 8, 1, b'b'];
                            udp::send(&socket, remote, &peer.packet(&batch).expect("two requests"))
                                .expect("send datagram");
                            let mut buffer = [0; 2048];
                            loop {
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer)
                                    .expect("receive datagram")
                                    && let Some(short) = peer
                                        .receive(wire, &socket, remote, None)
                                        .expect("server flight")
                                {
                                    let (number, body) =
                                        peer.open(short).expect("response").into_bound();
                                    let mut replies = Vec::new();
                                    for item in Frames::new(body.as_slice()) {
                                        let frame = item.expect("native frame");
                                        match frame {
                                            Item::Stream {
                                                id,
                                                offset,
                                                fin,
                                                data,
                                            } => {
                                                assert_eq!(offset, 0);
                                                assert!(fin);
                                                assert!(
                                                    (id == 4 && data == b"a")
                                                        || (id == 8 && data == b"b")
                                                );
                                                replies.push(id);
                                            }
                                            Item::Crypto { offset, data } => peer
                                                .crypto_data(Epoch::Application, offset, data)
                                                .expect("post-handshake TLS"),
                                            other => assert!(
                                                matches!(
                                                    other,
                                                    Item::Padding
                                                        | Item::Ping
                                                        | Item::Done
                                                        | Item::Ack { .. }
                                                        | Item::NewToken(_)
                                                        | Item::NewCid { .. }
                                                        | Item::MaxData(_)
                                                        | Item::MaxStreamData { .. }
                                                        | Item::MaxStreamsBidi(_)
                                                        | Item::MaxStreamsUni(_)
                                                ),
                                                "{other:?}"
                                            ),
                                        }
                                    }
                                    let ack = peer
                                        .packet(&bytes::ack(number.get()).expect("ACK number"))
                                        .expect("response ACK");
                                    udp::send(&socket, remote, &ack).expect("send datagram");
                                    if !replies.is_empty() {
                                        replies.sort_unstable();
                                        assert_eq!(
                                            replies,
                                            [4, 8],
                                            "both responses in the same packet"
                                        );
                                        break;
                                    }
                                }
                                cid::advance(app, deadline).expect("peer exchange");
                            }
                            let stream = stream::Id::ZERO;
                            udp::send(
                                &socket,
                                remote,
                                &peer.packet(b"\x0a\x00\x06leased").expect("STREAM"),
                            )
                            .expect("send datagram");
                            let key = loop {
                                let history = state.attempts.take();
                                let key = history.iter().find_map(|&(owner, event, key)| {
                                    (owner == handle && event == Event::Readable { id: stream })
                                        .then_some(key)
                                        .flatten()
                                });
                                state.attempts.set(history);
                                if let Some(key) = key {
                                    break key;
                                }
                                cid::advance(app, deadline).expect("peer exchange");
                            };
                            let code = Code::from_u8(0x5a);
                            udp::send(
                                &socket,
                                remote,
                                &peer
                                    .packet(&[0x04, 0, 0x40, 0x5a, 6])
                                    .expect("RESET_STREAM"),
                            )
                            .expect("send datagram");
                            loop {
                                let history = state.attempts.take();
                                let mut resets = history.iter().filter(|&&(owner, event, _)| {
                                    owner == handle
                                        && event
                                            == Event::Reset {
                                                id: stream,
                                                error_code: code,
                                            }
                                });
                                let first = resets.next().and_then(|r| r.2);
                                if let Some(second) = resets.next() {
                                    assert_eq!(first, Some(key));
                                    assert_eq!(second.2, Some(key));
                                    assert!(resets.next().is_none());
                                    break;
                                }
                                state.attempts.set(history);
                                cid::advance(app, deadline).expect("peer exchange");
                            }
                            assert!(!state.certificates.get());
                        } else {
                            for half in [16..216u16, 216..416] {
                                let mut frames = Vec::new();
                                for ordinal in half {
                                    request(&mut frames, ordinal);
                                }
                                udp::send(
                                    &socket,
                                    remote,
                                    &peer.packet(&frames).expect("requests"),
                                )
                                .expect("send datagram");
                            }
                            while state.attempts.len() < 400 {
                                cid::advance(app, deadline).expect("peer exchange");
                            }
                            delivered(&state, 400);
                            udp::send(
                                &socket,
                                remote,
                                &peer.packet(&[0x31, 1, b'x']).expect("DATAGRAM"),
                            )
                            .expect("send datagram");
                            while state.datagrams.is_empty() {
                                cid::advance(app, deadline).expect("peer exchange");
                            }
                            let mut frames = Vec::new();
                            for ordinal in 416..419 {
                                request(&mut frames, ordinal);
                            }
                            frames.extend([0x31, 1, b'y']);
                            udp::send(&socket, remote, &peer.packet(&frames).expect("mixed"))
                                .expect("send datagram");
                            while state.datagrams.len() < 2 || state.attempts.len() < 403 {
                                cid::advance(app, deadline).expect("peer exchange");
                            }
                            assert_eq!(state.datagrams.take(), [400, 401]);
                            delivered(&state, 403);
                            state
                                .close_at
                                .set(Some(stream::Id::new(420 * 4).expect("client bidi stream")));
                            let mut frames = Vec::new();
                            for ordinal in 419..422 {
                                request(&mut frames, ordinal);
                            }
                            udp::send(&socket, remote, &peer.packet(&frames).expect("closing"))
                                .expect("send datagram");
                            let mut buffer = [0; 2048];
                            'closed: loop {
                                if let Some(wire) = udp::recv(&socket, remote, &mut buffer)
                                    .expect("receive datagram")
                                    && let Some(short) = peer
                                        .receive(wire, &socket, remote, None)
                                        .expect("server flight")
                                {
                                    let (_, body) =
                                        peer.open(short).expect("server packet").into_bound();
                                    for item in Frames::new(body.as_slice()) {
                                        match item.expect("native frame") {
                                            Item::AppClose { code, .. } => {
                                                assert_eq!(code, 0x5b);
                                                break 'closed;
                                            }
                                            Item::Crypto { offset, data } => peer
                                                .crypto_data(Epoch::Application, offset, data)
                                                .expect("post-handshake TLS"),
                                            _ => {}
                                        }
                                    }
                                    continue;
                                }
                                cid::advance(app, deadline).expect("peer exchange");
                            }
                            delivered(&state, 405);
                        }
                        recovery::Teardown::try_finish(app, stop)
                    })
                    .expect("native retirement")
                    .expect("application");
                assert!(state.error.borrow().is_none(), "{:?}", state.error.borrow());
            })
            .expect("QUIC driver and receive retirement");
    }
}

fn request(frames: &mut Vec<u8>, ordinal: u16) {
    frames.push(0x0b);
    frames.extend((0x4000 | (ordinal * 4)).to_be_bytes());
    frames.extend([1, b'r']);
}

fn delivered(state: &Deferrals<'_>, count: usize) {
    let history = state.attempts.take();
    assert_eq!(history.len(), count);
    for (ordinal, (_, event, _)) in (16..).zip(&history) {
        assert!(matches!(event, Event::Readable { id } if id.get() == ordinal * 4));
    }
    state.attempts.set(history);
}
