pub mod common;

use common::{
    peer, recovery,
    suite::peers::{
        packet::Session,
        tls::{self, Authentication},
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
    conn::life::options::Options,
    errors::{self, Code},
    proto::{cid::Rotation, param},
    runtime::endpoint::{client, config::Config},
    wire::{frame, packet::cid},
};
use dope_test::harness::{peer as native, peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

#[test]
fn error_keeps_terminal() {
    let (signing, key) = peer::raw(0x61).expect("server identity");
    let auth = tls::client(key).expect("client authority");
    let params = param::Set::default();
    let original = cid::Id::try_from([0x51; 8]).expect("original destination");
    let local = cid::Id::try_from([0x62; 8]).expect("wire server identity");
    let mut encoded = Vec::new();
    params
        .bind_server(&local, &original, None, None)
        .encode(&mut encoded)
        .expect("server parameters");
    let mut server = Session::try_server(
        Arc::new(signing.server().expect("server TLS")),
        local,
        original,
        encoded,
    )
    .expect("wire server");
    let config = Config {
        max_conns: 1,
        outgoing_capacity: 8,
        outgoing_bytes_capacity: 16 << 10,
        packet_buffer_slots: 8,
        packet_buffer_bytes: 2048,
        cid_rotation: Rotation::disabled(),
        opening_lifetime: None,
    };
    let plan = client::Plan::<0>::new(common::retry::BIND, config).expect("client plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(config.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(common::retry::BIND).expect("wire server socket");
    socket.nonblock(true);
    let peer = socket.local_addr().expect("server address");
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
                let endpoint = plan
                    .bind(Authentication::default(), core.driver())
                    .expect("client endpoint");
                let remote = endpoint.local_addr();
                let mut completion = session::Completion::new();
                core.with_quiesce(&mut completion, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = TIMEOUT.into();
                    let handle = loop {
                        let mut turn = app.turn(bound).expect("connect turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let handle = endpoint
                                .connect_with(
                                    step.now(),
                                    peer,
                                    &auth,
                                    Options::try_from(params.clone()).expect("client options"),
                                    original.as_slice().to_vec(),
                                )
                                .expect("native client connection");
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("connect progress");
                            break handle;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("connect admission");
                    };
                    let mut buffer = [0; 2048];
                    loop {
                        let mut turn = app.turn(bound).expect("handshake turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("client handshake wire");
                                assert_eq!(from, remote);
                                if let Some(wire) = server
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("client handshake input")
                                {
                                    let _ = server.open(wire).expect("client protected input");
                                }
                                server
                                    .send(&socket, remote)
                                    .expect("server handshake output");
                            }
                        }
                        let ready = turn.step().is_some_and(|(endpoint, _)| {
                            assert!(endpoint.handler().errors.is_empty());
                            assert!(endpoint.handler().certificates.is_empty());
                            endpoint
                                .inspect(handle)
                                .is_some_and(|(_, _, view)| view.is_ready())
                                && !server.tls.is_handshaking()
                        });
                        if ready {
                            let _ = turn.finish().expect("handshake settlement");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("handshake wait");
                    }
                    loop {
                        let mut turn = app.turn(bound).expect("transaction turn");
                        if let Some((mut endpoint, step)) = turn.step() {
                            let result = endpoint
                                .with_conn(step.now(), handle, |connection| {
                                    let mut connection = connection?;
                                    connection.close(Code::from_u8(7), b"normal error".to_vec());
                                    Ok::<_, errors::Access>(Err::<(), u8>(7))
                                })
                                .expect("original connection");
                            assert_eq!(result, Err(7));
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("terminal publication progress");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("transaction admission");
                    }
                    let mut packets = 0;
                    loop {
                        let turn = app.turn(bound).expect("terminal wire turn");
                        match socket.recv_from(&mut buffer) {
                            Err(native::Error::Syscall(error)) if error.is_block() => {}
                            result => {
                                let (len, from) = result.expect("terminal datagram");
                                assert_eq!(from, remote);
                                packets += 1;
                                let wire = server
                                    .receive(&mut buffer[..len], &socket, remote, None)
                                    .expect("terminal epoch")
                                    .expect("Application terminal packet");
                                let opened = server.open(wire).expect("authenticated terminal");
                                let (&tag, tail) =
                                    opened.body().split_first().expect("terminal frame");
                                assert_eq!(tag, 0x1d);
                                let mut cursor = frame::decode::Cursor::new(tail);
                                assert_eq!(
                                    cursor.varint().expect("application close code").get(),
                                    7
                                );
                                let len = cursor.varint().expect("reason length");
                                assert_eq!(
                                    cursor.data(len).expect("original reason"),
                                    b"normal error"
                                );
                                assert!(
                                    cursor
                                        .rest()
                                        .iter()
                                        .all(|byte| *byte == frame::TYPE_PADDING)
                                );
                                assert_eq!(packets, 1);
                                let _ = turn.finish().expect("terminal wire settlement");
                                break;
                            }
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("terminal wire wait");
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
