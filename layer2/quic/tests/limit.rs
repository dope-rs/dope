pub mod common;

use common::{peer::Config, runtime::gso};
use dope_quic::{
    conn::stream::{Error, Event},
    errors::Code,
    wire::stream::Id,
};
use std::time::Duration;

#[test]
fn native_stream_admission_and_retirement() {
    for (bidi, uni, local_bidi, reset) in [
        (1, 0, None, false),
        (2, 0, Some(1), false),
        (2, 0, None, false),
        (0, 2, None, false),
        (0, 1, None, true),
    ] {
        let server_options = Config::new(1 << 20, 1 << 20, bidi, uni)
            .try_build()
            .expect("server transport");
        let mut client_options = Config::new(1 << 20, 1 << 20, bidi, uni)
            .try_build()
            .expect("client transport");
        if let Some(count) = local_bidi {
            client_options = client_options
                .into_builder()
                .local_bidi(count)
                .try_build()
                .expect("local stream capacity");
        }
        gso::run(
            server_options,
            client_options,
            Duration::from_secs(5),
            |app, server, client, bound| {
                let count = local_bidi.unwrap_or(bidi.max(uni) as usize);
                let quota_only = bidi == 1 && uni == 0;
                loop {
                    let mut turn = app.turn(bound).expect("stream admission turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                for ordinal in 0..count {
                                    let stream = if uni == 0 {
                                        conn.open_bidi().expect("bidirectional stream").send()
                                    } else {
                                        conn.open_uni().expect("unidirectional stream")
                                    };
                                    assert_eq!(
                                        stream.id().get(),
                                        (ordinal * 4 + usize::from(uni != 0) * 2) as u64
                                    );
                                    if reset {
                                        conn.reset(stream, Code::from_u8(0x42))
                                            .expect("reset stream");
                                    } else if !quota_only {
                                        conn.send(
                                            stream,
                                            if uni == 0 { b"request" } else { b"one-way" },
                                        )
                                        .expect("stream input");
                                        conn.finish(stream).expect("finish input");
                                    }
                                }
                                let result = if uni == 0 {
                                    conn.open_bidi().map(|id| id.id())
                                } else {
                                    conn.open_uni().map(|id| id.id())
                                };
                                assert!(matches!(
                                    (local_bidi, result),
                                    (Some(_), Err(Error::Capacity)) | (None, Err(Error::PeerLimit))
                                ));
                                if uni == 0 {
                                    assert!(matches!(conn.open_uni(), Err(Error::PeerLimit)));
                                }
                            });
                        let _ = turn.finish().expect("finish stream admission");
                        break;
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("stream admission wait");
                }
                if !quota_only {
                    if reset {
                        loop {
                            let mut turn = app.turn(bound).expect("reset delivery turn");
                            let delivered =
                                if let Some((endpoints, _)) = turn.step() {
                                    endpoints.server.handler().streams.iter().any(
                                        |(handle, event)| {
                                            *handle == server
                                                && matches!(event, Event::Reset { id, error_code }
                                        if id.get() == 2 && *error_code == Code::from_u8(0x42))
                                        },
                                    )
                                } else {
                                    false
                                };
                            if delivered {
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
                                let received = if let Some((mut endpoints, step)) = turn.step() {
                                    endpoints
                                        .server
                                        .with_conn(step.now(), server, |connection| {
                                            let mut conn = connection.expect("server access");
                                            let recv =
                                                conn.resolve_recv(id).expect("receive direction");
                                            let Some(held) = conn.hold(recv) else {
                                                return false;
                                            };
                                            let bytes = held.release(&mut conn);
                                            assert_eq!(
                                                bytes.as_slice(),
                                                if uni == 0 { b"request" } else { b"one-way" }
                                            );
                                            assert!(conn.is_recv_eof(recv));
                                            if uni == 0 {
                                                let send = conn
                                                    .resolve_send(id)
                                                    .expect("response direction");
                                                conn.send(send, b"response").expect("response");
                                                conn.finish(send).expect("response FIN");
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
                        if local_bidi.is_some() {
                            loop {
                                let mut turn = app.turn(bound).expect("response receive turn");
                                let received = if let Some((mut endpoints, step)) = turn.step() {
                                    endpoints
                                        .client
                                        .with_conn(step.now(), client, |connection| {
                                            let mut conn = connection.expect("client access");
                                            let recv = conn
                                                .resolve_recv(Id::new(0).expect("stream zero"))
                                                .expect("response direction");
                                            let Some(held) = conn.hold(recv) else {
                                                return false;
                                            };
                                            assert!(matches!(
                                                conn.open_bidi(),
                                                Err(Error::Capacity)
                                            ));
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
                        let opened = if let Some((mut endpoints, step)) = turn.step() {
                            endpoints
                                .client
                                .with_conn(step.now(), client, |connection| {
                                    let mut conn = connection.expect("client access");
                                    let result = if uni == 0 {
                                        conn.open_bidi().map(|id| id.id())
                                    } else {
                                        conn.open_uni().map(|id| id.id())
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
                }
            },
        )
        .expect("native application");
    }
}
