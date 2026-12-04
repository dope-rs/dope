use crate::common::{
    peer::raw,
    recovery,
    retry::BIND,
    suite::peers::{
        packet::{
            Session,
            frames::{Frames, Item},
        },
        tls::{self, Auth},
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
    conn::life::options::Options,
    errors::{self, Code},
    proto::{cid::Rotation, param},
    runtime::{
        endpoint::{client, config::Config, owner},
        mux::manage::NoServer,
    },
    wire::{frame, packet::cid},
};
use dope_test::harness::{
    peer::{self, udp::Socket},
    scenario::TIMEOUT,
};
use std::{sync::Arc, time::Duration};

#[test]
fn error_keeps_terminal() {
    let (signing, key) = raw(0x61).expect("server identity");
    let auth = tls::client(key).expect("client authority");
    let params = param::Set::default();
    let original = cid::Id::try_from([0x51; 8]).expect("original destination");
    let local = cid::Id::try_from([0x62; 8]).expect("wire server identity");
    let mut encoded = Vec::new();
    params
        .bind_server(&local, &original, None, None)
        .encode(&mut encoded)
        .expect("server parameters");
    let tls = signing.server().expect("server TLS");
    let mut server =
        Session::try_server(Arc::new(tls), local, original, encoded).expect("wire server");
    let config = Config {
        max_conns: 1,
        outgoing_capacity: 8,
        outgoing_bytes_capacity: 16 << 10,
        packet_buffer_slots: 8,
        packet_buffer_bytes: 2048,
        cid_rotation: Rotation::disabled(),
        opening_lifetime: None,
    };
    let plan = client::Plan::<0>::new(BIND, config).expect("client plan");
    let settings = Needs::from_tree(plan.as_ref())
        .expect("endpoint claim")
        .apply_exact(Config::driver(settings::Datagram::new(
            settings::Buffers::try_from(32_u32).expect("receive slots"),
            Len::try_from(config.packet_buffer_bytes).expect("receive capacity"),
        )))
        .expect("native resources");
    let socket = Socket::bind(BIND).expect("wire server socket");
    socket.nonblock(true);
    let peer = socket.local_addr().expect("server address");
    let (source, stop) = shutdown::Pair::new().expect("shutdown pair").split();
    let mut teardown = recovery::Teardown::new([Id::fixed::<0>()]);
    source.run(
        settings,
        (),
        (),
        &mut teardown,
        |(), _, core| {
            let endpoint = plan
                .bind::<_, owner::Owned>(Auth::default(), core.driver())
                .expect("client endpoint");
            let remote = endpoint.local_addr();
            session::Session::run_for(core, endpoint, TIMEOUT, |app| {
                let bound: Bound<Span> = TIMEOUT.into();
                let handle = loop {
                    let mut turn = app.turn(bound).expect("connect turn");
                    if let Some((mut endpoint, step)) = turn.step() {
                        assert!(matches!(endpoint.authority(), Err(NoServer)));
                        let handle = endpoint
                            .connect(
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
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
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
                            .is_some_and(|(_, _, view)| view.output().lifecycle.state.is_ready())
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
                            .connections(step.now())
                            .run(handle, |conn| {
                                let (_, mut conn) = conn?;
                                conn.close(Code::from_u8(7), b"normal error".to_vec());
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
                'terminal: loop {
                    let turn = app.turn(bound).expect("terminal wire turn");
                    match socket.recv_from(&mut buffer) {
                        Err(peer::Error::Syscall(error)) if error.is_block() => {}
                        result => {
                            let (len, from) = result.expect("terminal datagram");
                            assert_eq!(from, remote);
                            let Some(wire) = server
                                .receive(&mut buffer[..len], &socket, remote, None)
                                .expect("terminal epoch")
                            else {
                                turn.wait(bound, Duration::from_millis(10))
                                    .expect("terminal wire wait");
                                continue;
                            };
                            let opened = server.open(wire).expect("authenticated terminal");
                            let mut frames = Frames::new(opened.body());
                            while let Some(frame) = frames.next() {
                                let frame = frame.expect("authenticated frame");
                                if let Item::AppClose { code, reason } = frame {
                                    assert_eq!(code, 7);
                                    assert_eq!(reason, b"normal error");
                                    assert!(
                                        frames
                                            .rest()
                                            .iter()
                                            .all(|byte| *byte == frame::TYPE_PADDING)
                                    );
                                    let _ = turn.finish().expect("terminal wire settlement");
                                    break 'terminal;
                                }
                                assert!(
                                    matches!(frame, Item::Ping | Item::Padding | Item::Ack { .. }),
                                    "unexpected pre-close frame: {frame:?}"
                                );
                            }
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("terminal wire wait");
                }
                stop.fire().expect("shutdown");
                app.run(TIMEOUT).map(|_| ())
            })
            .expect("native retirement")
            .expect("application");
        },
        |native| native.expect("driver retirement"),
    );
    teardown.verify().expect("native receive retirement");
}
