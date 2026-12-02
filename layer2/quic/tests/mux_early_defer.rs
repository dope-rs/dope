pub mod common;

use common::{
    recovery,
    suite::{
        mux::dispatch::Defer,
        peers::{Authority, packet::Session},
    },
};
use dope::{
    core::{
        driver::{
            life::domain,
            route::Id,
            settings::{self, claim::Needs},
        },
        executor::{
            drive::clock::{Bound, Span},
            session,
        },
        io::datagram::payload::Len,
    },
    runtime::shutdown,
};
use dope_quic::{
    conn::{Epoch, life::tls::servers, stream::Event},
    proto::cid::Rotation,
    runtime::{
        endpoint::{self, config::Config, owner},
        receive,
    },
    wire::{frame, packet::cid, stream::Id as StreamId, varint::VarInt},
};
use dope_test::harness::{
    observe::VecCellExt as _, peer as native, peer::udp::Socket, scenario::TIMEOUT,
};
use std::{num::NonZero, rc::Rc, sync::Arc, time::Duration};

const ENDPOINT: Config = Config {
    max_conns: 1,
    outgoing_capacity: 16,
    outgoing_bytes_capacity: 64 << 10,
    packet_buffer_slots: 16,
    packet_buffer_bytes: 2048,
    cid_rotation: Rotation::disabled(),
    opening_lifetime: None,
};

#[test]
fn parks_until_established() {
    let auth = Authority::try_default().expect("original early authority");
    let params = Authority::params().expect("cached early credit");
    let pool = servers::Pool::<0>::new(auth.server, NonZero::<usize>::MIN);
    let stream = StreamId::new(0).expect("client bidi stream");
    for resumed in [false, true] {
        let original = cid::Id::try_from(if resumed { [0x52; 8] } else { [0x51; 8] })
            .expect("original destination");
        let local = cid::Id::try_from([0x53; 8]).expect("client identity");
        let mut encoded = Vec::new();
        params
            .bind_client(&local)
            .encode(&mut encoded)
            .expect("client parameters");
        let mut client = Session::try_parts(Arc::clone(&auth.client), local, original, encoded)
            .expect("same client cache");
        let initial = client.initial().expect("client Initial");
        let early = if resumed {
            let mut frame = vec![0x0b, 0, 8];
            frame.extend_from_slice(b"retained");
            Some(client.early(&frame).expect("cached early keys"))
        } else {
            None
        };
        let plan = endpoint::Plan::<0, receive::Copied>::new(ENDPOINT).expect("pooled server plan");
        let settings = Needs::from_tree(&plan)
            .expect("endpoint claim")
            .apply_exact(Config::driver(settings::Datagram::new(
                settings::Buffers::try_from(32_u32).expect("receive slots"),
                Len::try_from(ENDPOINT.packet_buffer_bytes).expect("receive capacity"),
            )))
            .expect("native resources");
        let socket = Socket::bind(common::retry::BIND).expect("client socket");
        socket.nonblock(true);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let generation = recovery::executor(source, settings);
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        let mut native = domain::Teardown::default();
        generation
            .run(
                &mut native,
                (),
                (),
                |(), _, core| {
                    let defer = Defer::default();
                    let events = Rc::clone(&defer.state);
                    let endpoint = owner::pool::Binding::<0>::new(&pool)
                        .bind(common::retry::BIND, defer, plan, core.driver())
                        .expect("same pooled authority");
                    let remote = endpoint.local_addr();
                    let mut completion = session::Completion::new();
                    core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                        let bound: Bound<Span> = TIMEOUT.into();
                        let mut buffer = [0; 2048];
                        assert_eq!(
                            socket.send_to(&initial, remote).expect("Initial send"),
                            initial.len()
                        );
                        if let Some(early) = early.as_ref() {
                            assert_eq!(
                                socket.send_to(early, remote).expect("early STREAM send"),
                                early.len()
                            );
                        }
                        loop {
                            let turn = app.turn(bound).expect("server handshake turn");
                            match socket.recv_from(&mut buffer) {
                                Err(native::Error::Syscall(error)) if error.is_block() => {}
                                result => {
                                    let (len, from) = result.expect("server handshake wire");
                                    assert_eq!(from, remote);
                                    let _ = client
                                        .receive(&mut buffer[..len], &socket, remote, None)
                                        .expect("server handshake input");
                                }
                            }
                            if !client.tls.is_handshaking() {
                                let _ = turn.finish().expect("handshake settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("handshake wait");
                        }
                        let first = if resumed {
                            loop {
                                let turn = app.turn(bound).expect("early notification turn");
                                let attempts = events.attempts.take();
                                let reads: Vec<_> = attempts
                                    .iter()
                                    .copied()
                                    .filter(|(_, event, _)| {
                                        *event == Event::Readable { id: stream }
                                    })
                                    .collect();
                                events.attempts.set(attempts);
                                assert_eq!(events.established.len(), 0);
                                if !reads.is_empty() {
                                    assert_eq!(reads.len(), 1, "early deferral parks");
                                    let first = reads[0];
                                    let _ = turn.finish().expect("early notification settlement");
                                    break Some(first);
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("early notification wait");
                            }
                        } else {
                            None
                        };
                        let finish = client.finish(None).expect("client Finished once");
                        assert_eq!(
                            socket.send_to(&finish, remote).expect("Finished send"),
                            finish.len()
                        );
                        if let Some(first) = first {
                            loop {
                                let mut turn =
                                    app.turn(bound).expect("established notification turn");
                                let consumed = turn.step().is_some_and(|(mut endpoint, step)| {
                                    if events.established.len() != 1 {
                                        return false;
                                    }
                                    let ready = events.established.take();
                                    let handle = ready[0];
                                    events.established.set(ready);
                                    let attempts = events.attempts.take();
                                    let reads: Vec<_> = attempts
                                        .iter()
                                        .copied()
                                        .filter(|(_, event, _)| {
                                            *event == Event::Readable { id: stream }
                                        })
                                        .collect();
                                    if reads.len() != 2 {
                                        events.attempts.set(attempts);
                                        return false;
                                    }
                                    assert_eq!(reads, [first, first]);
                                    events.attempts.set(attempts);
                                    let mut payload = Vec::new();
                                    endpoint.with_conn(step.now(), handle, |connection| {
                                        let mut connection = connection.expect("established peer");
                                        let stream = connection
                                            .resolve_recv(stream)
                                            .expect("same early stream");
                                        connection
                                            .recv(stream, &mut payload)
                                            .expect("retained early bytes");
                                    });
                                    assert_eq!(payload, b"retained");
                                    assert!(!events.certificates.get());
                                    true
                                });
                                if consumed {
                                    let _ =
                                        turn.finish().expect("accepted notification settlement");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("established notification wait");
                            }
                        } else {
                            loop {
                                let turn = app.turn(bound).expect("ticket turn");
                                match socket.recv_from(&mut buffer) {
                                    Err(native::Error::Syscall(error)) if error.is_block() => {}
                                    result => {
                                        let (len, from) = result.expect("server ticket wire");
                                        assert_eq!(from, remote);
                                        if let Some(wire) = client
                                            .receive(&mut buffer[..len], &socket, remote, None)
                                            .expect("server ticket epochs")
                                        {
                                            let opened =
                                                client.open(wire).expect("Application ticket keys");
                                            let number = opened.number();
                                            let mut rest = opened.body();
                                            while let Some((&tag, tail)) = rest.split_first() {
                                                let mut cursor = frame::decode::Cursor::new(tail);
                                                match tag {
                                                    frame::TYPE_PADDING
                                                    | frame::TYPE_PING
                                                    | frame::TYPE_HANDSHAKE_DONE => {}
                                                    frame::TYPE_ACK | frame::TYPE_ACK_ECN => {
                                                        let largest =
                                                            cursor.varint().expect("ACK largest");
                                                        cursor.skip().expect("ACK delay");
                                                        let count = cursor
                                                            .varint()
                                                            .expect("ACK range count");
                                                        let first = cursor
                                                            .varint()
                                                            .expect("ACK first range");
                                                        cursor
                                                            .ranges(count, largest, first)
                                                            .expect("ACK ranges");
                                                        if tag == frame::TYPE_ACK_ECN {
                                                            for _ in 0..3 {
                                                                cursor.skip().expect("ECN counter");
                                                            }
                                                        }
                                                    }
                                                    frame::TYPE_CRYPTO => client
                                                        .read_crypto(
                                                            Epoch::Application,
                                                            &mut cursor,
                                                        )
                                                        .expect("same TLS session ticket"),
                                                    frame::TYPE_NEW_TOKEN => {
                                                        let len =
                                                            cursor.varint().expect("token length");
                                                        cursor.data(len).expect("token");
                                                    }
                                                    frame::TYPE_NEW_CONNECTION_ID => {
                                                        cursor.skip().expect("CID sequence");
                                                        cursor.skip().expect("CID retire prior to");
                                                        let len = usize::from(
                                                            cursor
                                                                .array::<1>()
                                                                .expect("CID length")[0],
                                                        );
                                                        cursor.bytes(len, len).expect("CID");
                                                        cursor.array::<16>().expect("reset token");
                                                    }
                                                    tag => panic!("unexpected ticket frame {tag}"),
                                                }
                                                rest = cursor.rest();
                                            }
                                            let mut ack = vec![frame::TYPE_ACK];
                                            VarInt::try_from(number.get())
                                                .expect("ticket packet number")
                                                .encode(&mut ack)
                                                .expect("ACK largest");
                                            ack.extend_from_slice(&[0, 0, 0]);
                                            let ack = client.packet(&ack).expect("ticket ACK");
                                            assert_eq!(
                                                socket
                                                    .send_to(&ack, remote)
                                                    .expect("ticket ACK send"),
                                                ack.len()
                                            );
                                        }
                                    }
                                }
                                if matches!(&client.tls, rustls::quic::Connection::Client(client)
                            if client.tls13_tickets_received() > 0)
                                {
                                    assert_eq!(events.established.len(), 1);
                                    assert!(!events.certificates.get());
                                    let _ = turn.finish().expect("ticket settlement");
                                    break;
                                }
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("ticket wait");
                            }
                        }
                        stop.fire().expect("shutdown");
                        app.run_for(TIMEOUT).map(|_| ())
                    })
                    .expect("native retirement")
                    .expect("application");
                },
                &mut teardown,
            )
            .as_ref()
            .map_err(|error| error.cause())
            .expect("driver retirement");
        teardown.verify().expect("native receive retirement");
    }
}
