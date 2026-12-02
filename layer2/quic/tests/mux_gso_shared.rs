pub mod common;

use common::{
    recovery,
    retry::{BIND, ENDPOINT, Events as DriverEvents},
    runtime::gso::Events,
    suite::peers::packet::{Session, params},
};
use dope::{
    core::{
        driver::{life::domain, route::Id},
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::options::Options},
    proto::param,
    runtime::{
        endpoint::{config::Config, server},
        mux::handler::Shape,
        receive,
    },
    wire::{
        frame,
        packet::{
            cid,
            long::{self, sequence::Sequence as _},
        },
        varint::VarInt,
    },
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

#[test]
fn native_gso_keeps_destinations_padding_and_loss_shapes() {
    for (widths, destinations, lengths, lost) in [
        (
            &[8usize, 7, 6, 5][..],
            1usize,
            &[0usize, 3, 4, 5][..],
            0usize,
        ),
        (&[8usize; 8][..], 2usize, &[1150usize; 8][..], 0usize),
        (&[8usize][..], 1usize, &[5usize * 1150][..], 1usize),
        (&[8usize][..], 1usize, &[8usize * 1150][..], 4usize),
    ] {
        let (client, server, _) = params::configs::<0x47, 8>().expect("TLS configurations");
        let client = Arc::new(client);
        let params = param::Set::builder()
            .idle_ms(30_000)
            .udp_max(1200)
            .datagram(Some(65_535))
            .initial_data(1 << 20)
            .stream_uni(1 << 20)
            .uni_count(4)
            .try_build()
            .expect("transport parameters");
        let sockets: Vec<_> = (0..destinations)
            .map(|_| {
                let socket = Socket::bind(BIND).expect("peer socket");
                socket.nonblock(true);
                socket
            })
            .collect();
        let addresses: Vec<_> = sockets
            .iter()
            .map(|socket| socket.local_addr().expect("peer address"))
            .collect();
        let mut peers: Vec<_> = widths
            .iter()
            .copied()
            .enumerate()
            .map(|(index, width)| {
                let local = cid::Id::try_from(vec![0x10 + index as u8; width].as_slice())
                    .expect("original peer CID");
                let original = cid::Id::try_from((index as u64 + 1).to_be_bytes().as_slice())
                    .expect("original Initial CID");
                let mut encoded = Vec::new();
                params
                    .bind_client(&local)
                    .encode(&mut encoded)
                    .expect("client parameters");
                Session::try_parts(client.clone(), local, original, encoded).expect("peer session")
            })
            .collect();
        let initial: Vec<_> = peers
            .iter_mut()
            .map(|peer| peer.initial().expect("Initial"))
            .collect();
        let plan = server::Plan::<0, receive::Copied>::new(
            BIND,
            server,
            Options::builder()
                .params(params)
                .max_pmtu(1200)
                .try_build()
                .expect("server options"),
            Config {
                max_conns: peers.len(),
                packet_buffer_bytes: 1200,
                ..ENDPOINT
            },
        )
        .expect("server plan");
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(
            source,
            DriverEvents::settings(32, plan.as_ref()).expect("native claims"),
        );
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        let mut native = domain::Teardown::default();
        generation.run(
            &mut native, (), (),
            |(), _, core| {
let mut events = Events::default();
                let (endpoint, bound) = {
                    let driver = core.driver();
                    let bound: Bound<Span> = Duration::from_secs(5).into();
                    (plan.bind(&mut events, driver).expect("server endpoint"), bound)
                };
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    for (index, initial) in initial.iter().enumerate() {
                        assert_eq!(sockets[index % destinations].send_to(initial, remote)
                            .expect("Initial send"), initial.len());
                    }
                    let mut handshake_acks = Some(Vec::<(usize, u64)>::new());
                    let mut input = Some(lengths.iter().enumerate().map(|(index, &len)|
                        vec![if lost == 0 { 0xa0 + index as u8 } else { 0x80 | lost as u8 }; len])
                        .collect::<Vec<_>>());
                    let mut seen = Vec::new();
                    let mut original_numbers = Some(Vec::<u64>::new());
                    let mut loss_ack = None::<(Vec<u8>, usize)>;
                    let mut received_stream = Vec::<(usize, Vec<u8>)>::new();
                    let handle = loop {
                        for (socket_index, socket) in sockets.iter().enumerate() {
                            for _ in 0..16 {
                                let mut buffer = [0; 2048];
                                let (len, from) = match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => break,
                                    result => result.expect("native server datagram"),
                                };
                                assert_eq!(from, remote);
                                let mut wire = &mut buffer[..len];
                                while !wire.is_empty() {
                                    let first = wire[0];
                                    if first & 0x80 != 0 {
                                        if first & 0x30 == 0 {
                                            let packet = long::Admission::try_new(wire)
                                                .map_err(o3::mem::Rejected::discard)
                                                .expect("native Initial admission");
                                            let index = peers.iter().position(|peer|
                                                peer.local.as_slice() == packet.dcid().as_slice())
                                                .expect("Initial destination");
                                            assert_eq!(index % destinations, socket_index);
                                            let before = peers[index].tls.is_handshaking();
                                            let remaining = peers[index].receive_initial(
                                                packet, socket, remote, None,
                                            ).expect("Initial receive");
                                            if before && !peers[index].tls.is_handshaking() {
                                                let finished = peers[index].finish(None).expect("Finished");
                                                assert_eq!(socket.send_to(&finished, remote)
                                                    .expect("Finished send"), finished.len());
                                            }
                                            wire = remaining.unwrap_or(&mut []);
                                        } else {
                                            let packet = (&mut wire).first().expect("native long header");
                                            let source = packet.scid();
                                            let index = peers.iter().position(|peer| peer.target == source)
                                                .expect("Handshake source");
                                            assert_eq!(index % destinations, socket_index);
                                            let before = peers[index].tls.is_handshaking();
                                            peers[index].receive_long(
                                                packet, first, source, socket, remote, None,
                                            ).expect("Handshake receive");
                                            if before && !peers[index].tls.is_handshaking() {
                                                let finished = peers[index].finish(None).expect("Finished");
                                                assert_eq!(socket.send_to(&finished, remote)
                                                    .expect("Finished send"), finished.len());
                                            }
                                        }
                                        continue;
                                    }
                                    let index = peers.iter().position(|peer|
                                        wire[1..].starts_with(peer.local.as_slice()))
                                        .expect("admitted short destination");
                                    assert_eq!(index % destinations, socket_index);
                                    let start = len - wire.len();
                                    let wire_len = wire.len();
                                    let mut datagram = false;
                                    {
                                        let packet = peers[index].open(wire).expect("authenticated packet");
                                        let number = packet.number().get();
                                        let mut rest = packet.body();
                                        let mut elicits = false;
                                        let mut handshake_done = false;
                                        let mut fragments = Vec::new();
                                        let mut fin = false;
                                        while let Some((&tag, tail)) = rest.split_first() {
                                            let mut cursor = frame::decode::Cursor::new(tail);
                                            match tag {
                                                frame::TYPE_PADDING => {}
                                                frame::TYPE_PING => elicits = true,
                                                frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                    let largest = cursor.varint().expect("largest ACK");
                                                    cursor.skip().expect("ACK delay");
                                                    let count = cursor.varint().expect("ACK ranges");
                                                    let first = cursor.varint().expect("first ACK range");
                                                    cursor.ranges(count, largest, first).expect("ACK topology");
                                                    if tag == frame::TYPE_ACK_ECN {
                                                        for _ in 0..3 { cursor.skip().expect("ECN count"); }
                                                    }
                                                }
                                                frame::TYPE_CRYPTO => {
                                                    elicits = true;
                                                    peers[index].read_crypto(Epoch::Application, &mut cursor)
                                                        .expect("application TLS");
                                                }
                                                frame::TYPE_HANDSHAKE_DONE => {
                                                    elicits = true;
                                                    handshake_done = true;
                                                    assert!(!peers[index].tls.is_handshaking());
                                                }
                                                frame::TYPE_NEW_CONNECTION_ID => {
                                                    elicits = true;
                                                    cursor.skip().expect("CID sequence");
                                                    cursor.skip().expect("CID floor");
                                                    let n = usize::from(cursor.array::<1>().expect("CID length")[0]);
                                                    cursor.bytes(n, n).expect("CID");
                                                    cursor.array::<16>().expect("reset token");
                                                }
                                                frame::TYPE_NEW_TOKEN => {
                                                    elicits = true;
                                                    let n = cursor.varint().expect("token length");
                                                    cursor.data(n).expect("token");
                                                }
                                                tag if tag & 0xf8 == frame::TYPE_STREAM_BASE => {
                                                    assert_ne!(lost, 0);
                                                    elicits = true;
                                                    assert_eq!(cursor.varint().expect("stream").get(), 3);
                                                    let offset = if tag & 4 != 0 {
                                                        usize::try_from(cursor.varint().expect("stream offset").get())
                                                            .expect("host stream offset")
                                                    } else {
                                                        0
                                                    };
                                                    let data = if tag & 2 != 0 {
                                                        let len = cursor.varint().expect("stream length");
                                                        cursor.data(len).expect("stream data")
                                                    } else {
                                                        let len = cursor.rest().len();
                                                        cursor.bytes(len, len).expect("stream data")
                                                    };
                                                    let end = offset.checked_add(data.len()).expect("stream extent");
                                                    assert!(end <= lengths[0]);
                                                    if tag & 1 != 0 {
                                                        assert_eq!(end, lengths[0]);
                                                        fin = true;
                                                    }
                                                    fragments.push((offset, data.to_vec()));
                                                }
                                                0x30 | 0x31 => {
                                                    elicits = true;
                                                    datagram = true;
                                                    let data = if tag == 0x30 {
                                                        let n = cursor.rest().len();
                                                        cursor.bytes(n, n).expect("datagram")
                                                    } else {
                                                        let n = cursor.varint().expect("datagram length");
                                                        cursor.data(n).expect("datagram")
                                                    };
                                                    seen.push((index, data.to_vec()));
                                                }
                                                _ => panic!("unexpected authenticated frame"),
                                            }
                                            rest = cursor.rest();
                                        }
                                        let acknowledge = if handshake_done && handshake_acks.is_some() {
                                            handshake_acks.as_mut().expect("handshake ACK inputs")
                                                .push((index, number));
                                            None
                                        } else if !fragments.is_empty() {
                                            if let Some(numbers) = original_numbers.as_mut() {
                                                let discard = numbers.len() < lost;
                                                numbers.push(number);
                                                if !discard {
                                                    received_stream.extend(fragments);
                                                }
                                                if fin {
                                                    let numbers = original_numbers.take().expect("original stream packet numbers");
                                                    assert!(numbers.len() >= lost + 3,
                                                        "the received suffix crosses the original packet-loss threshold");
                                                    assert!(numbers.windows(2).all(|pair| pair[0] + 1 == pair[1]));
                                                    let largest = *numbers.last().expect("stream FIN packet");
                                                    let first = largest - numbers[lost];
                                                    let mut ack = vec![frame::TYPE_ACK];
                                                    VarInt::try_from(largest).expect("largest original packet")
                                                        .encode(&mut ack).expect("ACK largest");
                                                    ack.extend([0, 0]);
                                                    VarInt::try_from(first).expect("received suffix range")
                                                        .encode(&mut ack).expect("ACK first range");
                                                    let ack = peers[index].packet(&ack).expect("loss-inducing ACK");
                                                    loss_ack = Some((ack, numbers.len()));
                                                }
                                                None
                                            } else {
                                                received_stream.extend(fragments);
                                                Some(number)
                                            }
                                        } else {
                                            elicits.then_some(number)
                                        };
                                        if let Some(number) = acknowledge {
                                            let mut ack = vec![frame::TYPE_ACK];
                                            VarInt::try_from(number).expect("packet number")
                                                .encode(&mut ack).expect("ACK largest");
                                            ack.extend([0, 0, 0]);
                                            let ack = peers[index].packet(&ack).expect("ACK packet");
                                            assert_eq!(socket.send_to(&ack, remote).expect("ACK send"), ack.len());
                                        }
                                    }
                                    if datagram && destinations == 1 {
                                        assert_eq!(wire_len, 29);
                                        assert_eq!(buffer[start] & 3, 0, "one-byte packet number");
                                    }
                                    break;
                                }
                            }
                        }
                        if handshake_acks.as_ref().is_some_and(|acks|
                            (0..peers.len()).all(|index| acks.iter().any(|&(owner, _)| owner == index)))
                        {
                            for (index, number) in handshake_acks.take().expect("handshake ACK inputs") {
                                let mut ack = vec![frame::TYPE_ACK];
                                VarInt::try_from(number).expect("packet number")
                                    .encode(&mut ack).expect("ACK largest");
                                ack.extend([0, 0, 0]);
                                let ack = peers[index].packet(&ack).expect("ACK packet");
                                assert_eq!(sockets[index % destinations].send_to(&ack, remote)
                                    .expect("handshake ACK send"), ack.len());
                            }
                        }
                        let mut turn = app.turn(bound).expect("native group turn");
                        let done = if let Some((mut endpoint, step)) = turn.step() {
                            let ready = handshake_acks.is_none()
                                && endpoint.handler().established.len() == peers.len()
                                && endpoint.handler().settled.len() == endpoint.handler().accepted.len()
                                && endpoint.handler().established.iter().all(|handle| {
                                    let (_, _, conn) = endpoint.inspect(*handle).expect("native connection");
                                    [Epoch::Initial, Epoch::Handshake, Epoch::Application]
                                        .into_iter().all(|epoch| conn.unacked(epoch) == 0)
                                });
                            if loss_ack.is_some()
                                && endpoint.handler().settled.len() == endpoint.handler().accepted.len()
                            {
                                let handle = endpoint.handler().established[0];
                                let (_, _, connection) = endpoint.inspect(handle).expect("original stream sender");
                                let expected = loss_ack.as_ref().expect("owned ACK input").1;
                                assert_eq!(connection.unacked(Epoch::Application), expected,
                                    "the ACK input follows the original flight before any PTO publication");
                                let count: usize = endpoint.handler().accepted.iter().map(|(_, _, shape)| {
                                    match shape {
                                        Shape::Plain => 1,
                                        Shape::Segmented { datagrams, .. } => datagrams.get(),
                                    }
                                }).sum();
                                assert_eq!(count, expected);
                                endpoint.view().get_mut().accepted.clear();
                                endpoint.view().get_mut().settled.clear();
                                let (ack, _) = loss_ack.take().expect("owned loss ACK");
                                assert_eq!(sockets[0].send_to(&ack, remote).expect("loss ACK send"), ack.len());
                                None
                            } else if ready && let Some(payloads) = input.take() {
                                endpoint.enable_gso().expect("native GSO");
                                endpoint.view().get_mut().accepted.clear();
                                endpoint.view().get_mut().settled.clear();
                                for (index, payload) in payloads.into_iter().enumerate() {
                                    let handle = endpoint.handler().established.iter().copied()
                                        .find(|handle| {
                                            let (_, _, view) = endpoint.inspect(*handle)
                                                .expect("established native owner");
                                            view.local_cid_entries().any(|(_, bytes)| bytes == peers[index].target.as_slice())
                                        }).expect("original server CID owner");
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut connection = connection.expect("sending connection");
                                        if lost == 0 {
                                            connection.try_datagram(payload).expect("datagram admission");
                                        } else {
                                            let stream = connection.open_uni().expect("original stream credit");
                                            connection.send(stream, &payload).expect("original retry body");
                                            connection.finish(stream).expect("original FIN");
                                        }
                                    });
                                }
                                None
                            } else if ready && input.is_none() && (if lost == 0 {
                                seen.len() == peers.len()
                            } else {
                                original_numbers.is_none() && loss_ack.is_none()
                                    && received_stream.iter().map(|(_, data)| data.len()).sum::<usize>() == lengths[0]
                            }) {
                                let events = endpoint.handler();
                                assert!(events.transmitted.is_empty());
                                assert_eq!(events.certificates, 0);
                                assert!(events.received.is_none(), "{:?}", events.received);
assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
assert!(events.rejected.is_none(), "{:?}", events.rejected);
assert!(events.failed.is_none());
                                if lost != 0 {
                                    if lost == 1 {
                                        assert!(events.accepted.iter().any(|(_, bytes, shape)|
                                            matches!(shape, Shape::Plain) && *bytes > 1000));
                                        assert!(events.accepted.iter().all(|(_, _, shape)|
                                            matches!(shape, Shape::Plain)));
                                    } else {
                                        assert!(events.accepted.iter().any(|(_, _, shape)| matches!(
                                            shape, Shape::Segmented { datagrams, .. } if datagrams.get() >= 2
                                        )));
                                    }
                                    assert_eq!(events.accepted.len(), events.settled.len());
                                    assert!(events.accepted.iter().all(|(to, _, _)| *to == addresses[0]));
                                    received_stream.sort_unstable_by_key(|(offset, _)| *offset);
                                    let mut end = 0;
                                    for (offset, data) in &received_stream {
                                        assert_eq!(*offset, end);
                                        assert!(data.iter().all(|byte| *byte == (0x80 | lost as u8)));
                                        end += data.len();
                                    }
                                    assert_eq!(end, lengths[0]);
                                } else {
                                    assert_eq!(events.accepted.len(), destinations);
                                    assert_eq!(events.settled.len(), destinations);
                                    for address in &addresses {
                                        let (_, bytes, shape) = events.accepted.iter()
                                            .find(|(to, _, _)| to == address).expect("one native destination");
                                        let Shape::Segmented { segment_size, datagrams } = shape else {
                                            panic!("four peers share one native GSO train");
                                        };
                                        assert_eq!(datagrams.get(), 4);
                                        assert_eq!(*bytes, usize::from(segment_size.get()) * 4);
                                        if destinations == 1 { assert_eq!(segment_size.get(), 29); }
                                        assert!(events.settled.iter().any(|(to, _, len)|
                                            to == address && len == bytes));
                                    }
                                    for (index, len) in lengths.iter().copied().enumerate() {
                                        let position = seen.iter().position(|(owner, data)|
                                            *owner == index && data.len() == len
                                                && data.iter().all(|byte| *byte == 0xa0 + index as u8))
                                            .expect("every original peer payload");
                                        seen.swap_remove(position);
                                    }
                                    assert!(seen.is_empty());

                                }
                                let handle = endpoint.handler().established.iter().copied()
                                    .find(|handle| {
                                        let (_, _, view) = endpoint.inspect(*handle)
                                            .expect("same established receive owner");
                                        view.local_cid_entries().any(|(_, bytes)|
                                            bytes == peers[0].target.as_slice())
                                    }).expect("original peer zero owner");
                                Some(handle)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        if let Some(handle) = done {
                            let _ = turn.finish().expect("finish native group observations");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(1)).expect("native group wait");
                    };
                    if destinations == 1 && peers.len() == 4 {
                        assert!(app.inspect().get_ref().handler().streams.is_empty());
                        let mut frames = b"\x0b\x02\x08accepted".to_vec();
                        for token in 1u64..=65 {
                            frames.push(frame::TYPE_PATH_CHALLENGE);
                            frames.extend_from_slice(&token.to_ne_bytes());
                        }
                        let number = peers[0].next_packet_number();
                        let packet = peers[0].packet(&frames).expect("partial receive packet");
                        assert_eq!(sockets[0].send_to(&packet, remote)
                            .expect("partial receive input"), packet.len());
                        let mut replies = Vec::<[u8; 8]>::new();
                        loop {
                            let mut buffer = [0; 2048];
                            match sockets[0].recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("partial receive replies");
                                    assert_eq!(from, remote);
                                    let packet = peers[0].open(&mut buffer[..len])
                                        .expect("authenticated reply prefix");
                                    let mut rest = packet.body();
                                    while let Some((&tag, tail)) = rest.split_first() {
                                        let mut cursor = frame::decode::Cursor::new(tail);
                                        match tag {
                                            frame::TYPE_PADDING | frame::TYPE_PING => {}
                                            frame::TYPE_PATH_RESPONSE => {
                                                replies.push(*cursor.array::<8>().expect("reply token"));
                                                assert!(replies.len() <= 64);
                                            }
                                            frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                let largest = cursor.varint().expect("ACK largest");
                                                cursor.skip().expect("ACK delay");
                                                let count = cursor.varint().expect("ACK ranges");
                                                let first = cursor.varint().expect("ACK first range");
                                                cursor.ranges(count, largest, first)
                                                    .expect("ACK topology");
                                                assert!(largest.get() < number,
                                                    "the dropped packet was acknowledged");
                                                if tag == frame::TYPE_ACK_ECN {
                                                    for _ in 0..3 { cursor.skip().expect("ECN count"); }
                                                }
                                            }
                                            _ => panic!("unexpected partial receive response"),
                                        }
                                        rest = cursor.rest();
                                    }
                                }
                            }
                            let mut turn = app.turn(bound).expect("partial receive turn");
                            if let Some((mut endpoint, step)) = turn.step() {
                                let events = endpoint.handler();
                                assert!(events.transmitted.is_empty());
                                assert!(events.received.is_none(), "{:?}", events.received);
assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
assert!(events.rejected.is_none(), "{:?}", events.rejected);
assert!(events.failed.is_none());
                                if replies.len() == 64 && !events.streams.is_empty() {
                                    assert!(matches!(events.streams.as_slice(),
                                        [(owner, dope_quic::conn::stream::Event::Readable { id })]
                                        if *owner == handle && id.get() == 2));
                                    replies.sort_unstable();
                                    for (index, token) in replies.iter().enumerate() {
                                        assert_eq!(*token, (index as u64 + 1).to_ne_bytes());
                                    }
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut conn = connection.expect("same partial receive owner");
                                        let id = conn.resolve_recv(
                                            dope_quic::wire::stream::Id::new(2).expect("peer uni stream"),
                                        ).expect("received stream direction");
                                        let mut bytes = Vec::new();
                                        assert_eq!(conn.recv(id, &mut bytes), Ok(8));
                                        assert_eq!(bytes, b"accepted");
                                    });
                                    let _ = turn.finish().expect("finish partial receive observations");
                                    break;
                                }
                            }
                            turn.wait(bound, Duration::from_millis(1))
                                .expect("partial receive wait");
                        }
                    }
                    stop.fire().expect("shutdown");
                    app.run_for(TIMEOUT).map(|_| ())
                }).expect("session retirement").expect("native application");
assert!(events.received.is_none(), "{:?}", events.received);
assert!(events.receive_error.is_none(), "{:?}", events.receive_error);
assert!(events.rejected.is_none(), "{:?}", events.rejected);
assert!(events.transmitted.is_empty(), "{:?}", events.transmitted);
assert!(events.failed.is_none());
            },
            &mut teardown,
        ).as_ref().map_err(|error| error.cause()).expect("driver retirement");
        teardown.verify().expect("native retirement");
    }
}
