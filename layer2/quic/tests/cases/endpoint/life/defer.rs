use crate::common::{
    recovery,
    retry::BIND,
    suite::{
        mux::dispatch::Defer,
        peers::{
            Authority,
            packet::{
                Session, bytes,
                frames::{Frames, Item},
            },
        },
    },
};
use dope::core::executor::Build as _;
use dope::{
    core::{
        driver::{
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
        endpoint::{self, config::Config, owner::pool},
        receive,
    },
    wire::{packet::cid, stream},
};
use dope_test::harness::{
    observe::VecCellExt as _,
    peer::{self, udp::Socket},
    scenario::TIMEOUT,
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
    let stream = stream::Id::new(0).expect("client bidi stream");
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
            Some(client.long::<true>(&frame).expect("cached early keys"))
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
        let socket = Socket::bind(BIND).expect("client socket");
        socket.nonblock(true);
        let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
        let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
        source.run(
            settings,
            (),
            (),
            &mut teardown,
            |(), _, core| {
                let defer = Defer::default();
                let events = Rc::clone(&defer.state);
                let endpoint = pool::Binding::<0>::new(&pool)
                    .bind(BIND, defer, plan, core.driver())
                    .expect("same pooled authority");
                let remote = endpoint.local_addr();
                let result = session::Session::run_for(core, endpoint, TIMEOUT, |app| {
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
                            Err(peer::Error::Syscall(error)) if error.is_block() => {}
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
                                .filter(|(_, event, _)| *event == Event::Readable { id: stream })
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
                            let mut turn = app.turn(bound).expect("established notification turn");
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
                                assert!(reads == [first, first]);
                                events.attempts.set(attempts);
                                let mut payload = Vec::new();
                                endpoint.connections(step.now()).run(handle, |conn| {
                                    let (_, mut conn) = conn.expect("established peer");
                                    let stream =
                                        conn.registry().resolve_recv(stream).expect("same early stream");
                                    conn.receiver().recv(stream, &mut payload)
                                        .expect("retained early bytes");
                                });
                                assert_eq!(payload, b"retained");
                                assert!(!events.certificates.get());
                                true
                            });
                            if consumed {
                                let _ = turn.finish().expect("accepted notification settlement");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("established notification wait");
                        }
                    } else {
                        loop {
                            let turn = app.turn(bound).expect("ticket turn");
                            match socket.recv_from(&mut buffer) {
                                Err(peer::Error::Syscall(error)) if error.is_block() => {}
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
                                        for item in Frames::new(opened.body()) {
                                            match item.expect("ticket frame") {
                                                Item::Padding
                                                | Item::Ping
                                                | Item::Done
                                                | Item::Ack { .. }
                                                | Item::NewToken(_)
                                                | Item::NewCid { .. } => {}
                                                Item::Crypto { offset, data } => client
                                                    .crypto_data(Epoch::Application, offset, data)
                                                    .expect("same TLS session ticket"),
                                                item => panic!("unexpected ticket frame {item:?}"),
                                            }
                                        }
                                        let ack =
                                            bytes::ack(number.get()).expect("ticket packet number");
                                        let ack = client.packet(&ack).expect("ticket ACK");
                                        assert_eq!(
                                            socket.send_to(&ack, remote).expect("ticket ACK send"),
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
                    app.run(TIMEOUT).map(|_| ())
                });
                assert!(
                    events.error.borrow().is_none(),
                    "{:?}",
                    events.error.borrow()
                );
                result.expect("native retirement").expect("application");
            },
            |native| native.expect("driver retirement"),
        );
        teardown.verify().expect("native receive retirement");
    }
}
