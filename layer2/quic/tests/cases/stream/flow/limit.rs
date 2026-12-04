use crate::common::{peer::Config, runtime::gso};
use dope_quic::conn::life::options::{self, Options};
use dope_quic::{
    conn::stream::{Error, Event},
    errors::Code,
    wire::stream::Id,
};
use std::time::Duration;

#[test]
fn admission_and_retirement() {
    for (bidi, uni, local, reset) in [
        (2, 0, Some(1), false),
        (2, 0, None, false),
        (0, 2, None, false),
        (0, 1, None, true),
    ] {
        let srv_opts = Config::new(1 << 20, 1 << 20, bidi, uni)
            .try_build()
            .expect("server transport");
        let mut cli_opts = Config::new(1 << 20, 1 << 20, bidi, uni)
            .try_build()
            .expect("client transport");
        if let Some(count) = local {
            let mut draft: options::Config = cli_opts.into();
            draft.streams.local_bidi = count;
            cli_opts = Options::try_from(draft).expect("local stream capacity");
        }
        gso::Pair::try_run(
            srv_opts,
            cli_opts,
            Duration::from_secs(5),
            |app, server, client, bound| {
                let count = local.unwrap_or(bidi.max(uni) as usize);
                loop {
                    let mut turn = app.turn(bound).expect("stream admission turn");
                    if let Some((mut peers, step)) = turn.step() {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            for ordinal in 0..count {
                                let stream = if uni == 0 {
                                    conn.sender().open_bidi().expect("bidirectional stream").send()
                                } else {
                                    conn.sender().open_uni().expect("unidirectional stream")
                                };
                                assert_eq!(
                                    stream.id().get(),
                                    (ordinal * 4 + usize::from(uni != 0) * 2) as u64
                                );
                                if reset {
                                    conn.sender().reset(stream, Code::from_u8(0x42), &mut ())
                                        .expect("reset stream");
                                } else {
                                    conn.sender().send(
                                        stream,
                                        if uni == 0 { b"request" } else { b"one-way" },
                                    )
                                    .expect("stream input");
                                    conn.sender().finish(stream).expect("finish input");
                                }
                            }
                            let result = if uni == 0 {
                                conn.sender().open_bidi().map(|id| id.id())
                            } else {
                                conn.sender().open_uni().map(|id| id.id())
                            };
                            assert!(matches!(
                                (local, result),
                                (Some(_), Err(Error::Capacity)) | (None, Err(Error::PeerLimit))
                            ));
                            if uni == 0 {
                                assert!(matches!(conn.sender().open_uni(), Err(Error::PeerLimit)));
                            }
                        });
                        let _ = turn.finish().expect("finish stream admission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("stream admission wait");
                }
                if reset {
                    loop {
                        let mut turn = app.turn(bound).expect("reset delivery turn");
                        let arrived = if let Some((peers, _)) = turn.step() {
                            peers
                                .server
                                .handler()
                                .streams
                                .iter()
                                .any(|(handle, event)| {
                                    *handle == server
                                        && matches!(event, Event::Reset { id, error_code }
                                    if id.get() == 2 && *error_code == Code::from_u8(0x42))
                                })
                        } else {
                            false
                        };
                        if arrived {
                            let _ = turn.finish().expect("finish reset observation");
                            break;
                        }
                        turn.wait(bound, Duration::from_millis(10))
                            .expect("reset wait");
                    }
                } else {
                    for ordinal in 0..count {
                        let id = Id::new((ordinal * 4 + usize::from(uni != 0) * 2) as u64)
                            .expect("observed stream number");
                        loop {
                            let mut turn = app.turn(bound).expect("request receive turn");
                            let received = if let Some((mut peers, step)) = turn.step() {
                                peers.server.connections(step.now()).run(server, |conn| {
                                    let (_, mut conn) = conn.expect("server access");
                                    let recv =
                                        conn.registry().resolve_recv(id).expect("receive direction");
                                    let Some(held) = conn.receiver().hold(recv) else {
                                        return false;
                                    };
                                    let bytes = held.release(&mut conn);
                                    assert_eq!(
                                        bytes.as_slice(),
                                        if uni == 0 { b"request" } else { b"one-way" }
                                    );
                                    assert!(conn.registry().is_recv_eof(recv));
                                    if uni == 0 {
                                        let send =
                                            conn.registry().resolve_send(id).expect("response direction");
                                        conn.sender().send(send, b"response").expect("response");
                                        conn.sender().finish(send).expect("response FIN");
                                    }
                                    true
                                })
                            } else {
                                false
                            };
                            if received {
                                let _ = turn.finish().expect("finish request release");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("request wait");
                        }
                    }
                    if local.is_some() {
                        loop {
                            let mut turn = app.turn(bound).expect("response receive turn");
                            let received = if let Some((mut peers, step)) = turn.step() {
                                peers.client.connections(step.now()).run(client, |conn| {
                                    let (_, mut conn) = conn.expect("client access");
                                    let recv = conn
                                        .registry().resolve_recv(Id::new(0).expect("stream zero"))
                                        .expect("response direction");
                                    let Some(held) = conn.receiver().hold(recv) else {
                                        return false;
                                    };
                                    assert!(matches!(conn.sender().open_bidi(), Err(Error::Capacity)));
                                    assert_eq!(held.release(&mut conn), b"response");
                                    true
                                })
                            } else {
                                false
                            };
                            if received {
                                let _ = turn.finish().expect("finish response release");
                                break;
                            }
                            turn.wait(bound, Duration::from_millis(10))
                                .expect("response wait");
                        }
                    }
                }
                loop {
                    let mut turn = app.turn(bound).expect("retirement turn");
                    let opened = if let Some((mut peers, step)) = turn.step() {
                        peers.client.connections(step.now()).run(client, |conn| {
                            let (_, mut conn) = conn.expect("client access");
                            let result = if uni == 0 {
                                conn.sender().open_bidi().map(|id| id.id())
                            } else {
                                conn.sender().open_uni().map(|id| id.id())
                            };
                            match result {
                                Ok(id) => {
                                    assert_eq!(
                                        id.get(),
                                        (count * 4 + usize::from(uni != 0) * 2) as u64
                                    );
                                    true
                                }
                                Err(Error::Capacity | Error::PeerLimit) => false,
                                Err(error) => {
                                    panic!("unexpected stream retirement error: {error:?}")
                                }
                            }
                        })
                    } else {
                        false
                    };
                    if opened {
                        let _ = turn.finish().expect("finish fresh stream admission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("retirement wait");
                }
            },
        )
        .expect("native application");
    }
}
