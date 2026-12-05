use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, once, wait_for};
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
                once(app, bound, WAIT, |mut turn| {
                    assert_live(turn.client(), client, |mut conn| {
                        for ordinal in 0..count {
                            let stream = if uni == 0 {
                                conn.sender()
                                    .open_bidi()
                                    .expect("bidirectional stream")
                                    .send()
                            } else {
                                conn.sender().open_uni().expect("unidirectional stream")
                            };
                            assert_eq!(
                                stream.id().get(),
                                (ordinal * 4 + usize::from(uni != 0) * 2) as u64
                            );
                            if reset {
                                conn.sender()
                                    .reset(stream, Code::from_u8(0x42), &mut ())
                                    .expect("reset stream");
                            } else {
                                conn.sender()
                                    .send(stream, if uni == 0 { b"request" } else { b"one-way" })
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
                })
                .expect("stream admission");
                if reset {
                    wait_for(app, bound, WAIT, |Step(peers, _)| {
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
                    })
                    .expect("reset delivery turn")
                } else {
                    for ordinal in 0..count {
                        let id = Id::new((ordinal * 4 + usize::from(uni != 0) * 2) as u64)
                            .expect("observed stream number");
                        wait_for(app, bound, WAIT, |mut turn| {
                            assert_live(turn.server(), server, |mut conn| {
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
                                    let send = conn
                                        .registry()
                                        .resolve_send(id)
                                        .expect("response direction");
                                    conn.sender().send(send, b"response").expect("response");
                                    conn.sender().finish(send).expect("response FIN");
                                }
                                true
                            })
                        })
                        .expect("request receive turn")
                    }
                    if local.is_some() {
                        wait_for(app, bound, WAIT, |mut turn| {
                            assert_live(turn.client(), client, |mut conn| {
                                let recv = conn
                                    .registry()
                                    .resolve_recv(Id::new(0).expect("stream zero"))
                                    .expect("response direction");
                                let Some(held) = conn.receiver().hold(recv) else {
                                    return false;
                                };
                                assert!(matches!(conn.sender().open_bidi(), Err(Error::Capacity)));
                                assert_eq!(held.release(&mut conn), b"response");
                                true
                            })
                        })
                        .expect("response receive turn")
                    }
                }
                wait_for(app, bound, WAIT, |mut turn| {
                    assert_live(turn.client(), client, |mut conn| {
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
                })
                .expect("retirement turn")
            },
        )
        .expect("native application");
    }
}
