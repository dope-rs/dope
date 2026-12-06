use crate::assert_live;
use crate::common::peer::udp::recv;
use crate::common::suite::drive::{Step, WAIT, once, until, wait_for};
use crate::common::suite::peers::packet::recv_open;
use dope::core::executor::session;
use dope_quic::config::keys;

use crate::common::{
    peer::Config,
    recovery,
    retry::{self, BIND, ENDPOINT},
    runtime::gso::{self, Events},
    suite::peers::packet::{
        self, Session, bytes,
        frames::{Frames, Item},
    },
};
use dope::core::{
    driver::route,
    executor::drive::clock::{Bound, Span},
};
use dope_quic::{
    conn::{
        Epoch,
        id::{Driver, Handle},
        stream::{Error, Event},
    },
    errors::Code,
    runtime::{endpoint::server, receive},
    wire::{frame, packet::cid, stream::Id},
};
use dope_test::harness::Executor;
use dope_test::harness::{peer::udp::Socket, scenario::TIMEOUT};
use std::{sync::Arc, time::Duration};

#[test]
fn retains_local_reset() {
    let (signing, public) = crate::common::peer::raw(0x47).expect("identity");
    let options = Config::default().try_build().expect("server transport");
    let client = keys::Identity::client(public).expect("client TLS");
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
    let settings = retry::Events::settings(32, plan.as_ref()).expect("native claims");
    recovery::Teardown::new([route::Id::fixed::<0>()])
        .try_run(Executor((), settings), |core| {
            let mut events = Events::default();
            let endpoint = plan
                .bind(&mut events, core.driver())
                .expect("server endpoint");
            let remote = endpoint.local_addr();
            session::PROPAGATE
                .run_for(core, endpoint, TIMEOUT, |app| {
                    let bound: Bound<Span> = Duration::from_secs(5).into();
                    let initial = peer.initial().expect("client Initial");
                    assert_eq!(
                        socket.send_to(&initial, remote).expect("Initial send"),
                        initial.len()
                    );
                    let mut buffer = [0; 2048];
                    let finished = loop {
                        if let Some(wire) =
                            recv(&socket, remote, &mut buffer).expect("server handshake")
                        {
                            assert!(
                                peer.receive(wire, &socket, remote, None)
                                    .expect("server TLS input")
                                    .is_none()
                            );
                            match peer.finish(None) {
                                Ok(finished) => break finished,
                                Err(packet::Error::NotDone) => {}
                                Err(error) => panic!("client Finished: {error:?}"),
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
                    let server = until(app, bound, WAIT, |Step(endpoint, _)| {
                        assert!(
                            endpoint.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoint.handler().transmitted
                        );
                        if let Some(&handle) = endpoint.handler().established.first() {
                            let (_, _, view) = endpoint.inspect(handle).expect("installed server");
                            if view.output().lifecycle.state.is_ready() {
                                return Some(handle);
                            }
                        }
                        None
                    })
                    .expect("server ready");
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
                    wait_for(app, bound, WAIT, |Step(mut endpoint, step)| {
                        assert_live(endpoint.connections(step.now()), server, |conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(reset)
                                .expect("announced receive direction");
                            conn.registry().is_recv_eof(recv)
                        })
                    })
                    .expect("stream announcement");
                    let live = once(app, bound, WAIT, |Step(mut endpoint, step)| {
                        assert_live(endpoint.connections(step.now()), server, |mut conn| {
                            let reset = conn
                                .registry()
                                .resolve_send(reset)
                                .expect("reset send direction");
                            let live = conn.sender().open_uni().expect("independent live stream");
                            conn.sender()
                                .send(reset, b"discarded")
                                .expect("reset bytes");
                            conn.sender().send(live, b"survives").expect("live bytes");
                            conn.sender().finish(live).expect("live final size");
                            conn.sender()
                                .reset(reset, Code::ZERO, &mut ())
                                .expect("local reset");
                            live.id()
                        })
                    })
                    .expect("local reset");
                    let mut frames = vec![frame::TYPE_STOP_SENDING, 0];
                    frames.extend_from_slice(&[0xff; 8]);
                    let stop_buf = peer.packet(&frames).expect("STOP ciphertext");
                    assert_eq!(
                        socket.send_to(&stop_buf, remote).expect("STOP send"),
                        stop_buf.len()
                    );
                    wait_for(app, bound, WAIT, |Step(endpoint, _)| {
                        assert!(
                            endpoint.handler().transmitted.is_empty(),
                            "{:?}",
                            endpoint.handler().transmitted
                        );
                        endpoint.handler().streams.iter().any(|(owner, event)| {
                            *owner == server
                                && matches!(event, Event::Stopped { id, error_code }
                        if *id == reset && *error_code == Code::MAX)
                        })
                    })
                    .expect("STOP before RESET ACK");
                    let mut reset_at = None;
                    let mut received = [0; 8];
                    let mut final_at = None;
                    while reset_at.is_none() || final_at != Some(8) || received != *b"survives" {
                        if let Some(packet) = recv_open(&mut peer, &socket, remote, &mut buffer)
                            .expect("server application protection")
                        {
                            let number = packet.number().get();
                            let mut frames = Frames::new(packet.body());
                            while let Some(item) =
                                frames.next_event(&mut peer).expect("application frame")
                            {
                                match item {
                                    Item::Reset { id, code, size } => {
                                        assert_eq!((id, code), (reset.get(), 0));
                                        if let Some(previous) = reset_at.replace((code, size)) {
                                            assert_eq!(previous, (code, size));
                                        }
                                    }
                                    Item::Stream {
                                        id,
                                        offset,
                                        fin,
                                        data,
                                    } => {
                                        assert_eq!(id, live.get());
                                        let start =
                                            usize::try_from(offset).expect("small stream offset");
                                        let end =
                                            start.checked_add(data.len()).expect("stream end");
                                        assert_eq!(b"survives".get(start..end), Some(data));
                                        received
                                            .get_mut(start..end)
                                            .expect("live range")
                                            .copy_from_slice(data);
                                        if fin {
                                            assert_eq!(end, 8);
                                            final_at = Some(end);
                                        }
                                    }
                                    other => assert!(
                                        other.is_flow() || matches!(other, Item::Ack { .. }),
                                        "unexpected stream frame {other:?}"
                                    ),
                                }
                            }
                            let ack = bytes::ack(number).expect("observed packet number");
                            let ack = peer.packet(&ack).expect("explicit RESET/live ACK");
                            assert_eq!(socket.send_to(&ack, remote).expect("ACK send"), ack.len());
                        }
                        let mut turn = app.turn(bound).expect("RESET/live turn");
                        if let Some((endpoint, _)) = turn.step() {
                            assert!(
                                endpoint.handler().transmitted.is_empty(),
                                "{:?}",
                                endpoint.handler().transmitted
                            );
                        }
                        if reset_at.is_some() && final_at == Some(8) && received == *b"survives" {
                            let _ = turn.finish().expect("finish RESET/live");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("RESET/live wait");
                    }
                    assert_eq!(reset_at.map(|value| value.0), Some(0));
                })
                .expect("session retirement");
            assert!(events.error.is_none(), "{:?}", events.error);
            assert!(events.transmitted.is_empty(), "{:?}", events.transmitted);
        })
        .expect("native lifecycle")
        .expect("native retirement");
}

fn resets<'d>(
    events: &Events<'d, 1>,
    client: Handle<Driver<'d>, 1>,
    stream: Id,
    code: u8,
) -> usize {
    let expected = (
        client,
        Event::Reset {
            id: stream,
            error_code: Code::from_u8(code),
        },
    );
    events
        .streams
        .iter()
        .filter(|event| *event == &expected)
        .count()
}

fn peer_reset<'d, const HELD: bool>(
    app: &mut session::App<'_, '_, 'd, gso::Pair<'_, 'd, '_>, recovery::Teardown<2>>,
    bound: Bound<Span>,
    server: Handle<Driver<'d>, 0>,
    client: Handle<Driver<'d>, 1>,
    stream: Id,
    code: u8,
) {
    let wait = Duration::from_millis(10);
    once(app, bound, wait, |mut turn| {
        assert_live(turn.server(), server, |mut conn| {
            let send = conn
                .registry()
                .resolve_send(stream)
                .expect("reset send direction");
            conn.sender()
                .reset(send, Code::from_u8(code), &mut ())
                .expect("peer RESET");
        });
    })
    .expect("peer RESET");
    loop {
        let mut turn = app.turn(bound).expect("receive RESET turn");
        if let Some((mut peers, step)) = turn.step() {
            let count = resets(peers.client.handler(), client, stream, code);
            assert!(count <= 1);
            let ready = if HELD {
                let (_, _, view) = peers.server.inspect(server).expect("RESET sender");
                count == 1
                    && view
                        .output()
                        .recovery
                        .packet_journals
                        .count(Epoch::Application)
                        == 0
            } else {
                count == 1
            };
            if ready {
                if HELD {
                    assert_live(peers.server.connections(step.now()), server, |mut conn| {
                        assert!(matches!(conn.sender().open_uni(), Err(Error::PeerLimit)));
                    });
                }
                turn.finish().expect("finish RESET observation");
                return;
            }
        }
        turn.wait(bound, wait).expect("receive RESET wait");
    }
}

#[test]
fn reset_retains_owners() {
    for code in [0x93, 0x91, 0x92] {
        let mut config = Config::new(5, 5, if code == 0x92 { 0 } else { 8 }, 1);
        if code == 0x92 {
            config.local = Some([0, 1]);
        }
        let srv_opts = config.try_build().expect("server transport");
        let cli_opts = config.try_build().expect("client transport");
        gso::Pair::try_run(
            srv_opts,
            cli_opts,
            Duration::from_secs(5),
            |app, server, client, bound| {
                let stream = once(app, bound, WAIT, |mut turn| {
                    assert_live(turn.server(), server, |mut conn| {
                        let stream = conn.sender().open_uni().expect("configured send stream");
                        conn.sender()
                            .send(stream, if code == 0x92 { b"waste" } else { b"owned" })
                            .expect("five receive bytes");
                        stream.id()
                    })
                })
                .expect("receive owner send");
                wait_for(app, bound, WAIT, |Step(peers, _)| {
                    assert!(
                        peers.server.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.server.handler().transmitted
                    );
                    let (_, _, view) = peers.server.inspect(server).expect("server data");
                    view.send().charge().wire_bytes == 0
                })
                .expect("five bytes admission");
                if code == 0x93 {
                    let credit = once(app, bound, WAIT, |mut turn| {
                        assert_live(turn.client(), client, |mut conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(stream)
                                .expect("receive direction");
                            let (buffer, credit) = conn
                                .receiver()
                                .hold(recv)
                                .expect("owned batch")
                                .into_parts();
                            assert_eq!(buffer, b"owned");
                            drop(buffer);
                            credit.release_conn(&mut conn).detach(&mut conn)
                        })
                    })
                    .expect("connection credit return");
                    peer_reset::<true>(app, bound, server, client, stream, code);
                    once(app, bound, WAIT, |Step(mut peers, step)| {
                        peers.client.connections(step.now()).run(client, |conn| {
                            credit
                                .release(&mut conn.expect("same client access").1)
                                .map_err(|error| error.kind())
                                .expect("same credit origin");
                        });
                    })
                    .expect("local credit return");
                } else if code == 0x91 {
                    let held = once(app, bound, WAIT, |mut turn| {
                        assert_live(turn.client(), client, |mut conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(stream)
                                .expect("receive direction");
                            conn.receiver()
                                .hold(recv)
                                .expect("owned batch")
                                .detach(&mut conn)
                        })
                    })
                    .expect("held receive");
                    peer_reset::<true>(app, bound, server, client, stream, code);
                    once(app, bound, WAIT, |mut turn| {
                        assert_live(turn.client(), client, |mut conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(stream)
                                .expect("reset receive direction");
                            conn.sender()
                                .stop(recv, Code::MAX)
                                .expect("late stop after RESET");
                            let bytes = held
                                .release(&mut conn)
                                .map_err(|error| error.kind())
                                .expect("same held origin");
                            assert_eq!(bytes, b"owned");
                        });
                    })
                    .expect("late STOP and held return");
                } else {
                    peer_reset::<false>(app, bound, server, client, stream, code);
                }
                let next = until(app, bound, WAIT, |Step(mut peers, step)| {
                    assert!(
                        peers.server.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.server.handler().transmitted
                    );
                    assert!(
                        peers.client.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.client.handler().transmitted
                    );
                    let next =
                        assert_live(peers.server.connections(step.now()), server, |mut conn| {
                            match conn.sender().open_uni() {
                                Ok(next) => {
                                    if code != 0x93 {
                                        conn.sender()
                                            .send(
                                                next,
                                                if code == 0x91 { b"again" } else { b"fresh" },
                                            )
                                            .expect("replacement bytes");
                                        conn.sender().finish(next).expect("replacement FIN");
                                    }
                                    Some(next.id())
                                }
                                Err(Error::PeerLimit | Error::Capacity) => None,
                                Err(error) => panic!("unexpected replacement error: {error:?}"),
                            }
                        });
                    let next = next?;
                    assert_ne!(next, stream);
                    Some(next)
                })
                .expect("replacement stream");
                if code != 0x93 {
                    wait_for(app, bound, WAIT, |Step(peers, _)| {
                        let (_, _, view) =
                            peers.server.inspect(server).expect("replacement sender");
                        view.send().charge().wire_bytes == 0
                    })
                    .expect("replacement delivery");
                    once(app, bound, WAIT, |mut turn| {
                        assert_live(turn.client(), client, |mut conn| {
                            let recv = conn
                                .registry()
                                .resolve_recv(next)
                                .expect("replacement receive direction");
                            let bytes = conn
                                .receiver()
                                .hold(recv)
                                .expect("replacement batch")
                                .release(&mut conn);
                            assert_eq!(
                                bytes.as_slice(),
                                if code == 0x91 { b"again" } else { b"fresh" }
                            );
                            assert!(conn.registry().is_recv_eof(recv));
                        });
                    })
                    .expect("replacement receive");
                }
                once(app, bound, WAIT, |Step(peers, _)| {
                    assert!(
                        peers.server.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.server.handler().transmitted
                    );
                    assert!(
                        peers.client.handler().transmitted.is_empty(),
                        "{:?}",
                        peers.client.handler().transmitted
                    );
                    assert_eq!(resets(peers.client.handler(), client, stream, code), 1);
                })
                .expect("terminal reset observations");
            },
        )
        .expect("native reset owner");
    }
}
