use crate::assert_live;
use crate::common::suite::drive::{Step, WAIT, wait_for};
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
    let one: &[(u64, &[u64])] = &[(1, &[0])];
    let two: &[(u64, &[u64])] = &[(2, &[0, 1])];
    let mixed: &[(u64, &[u64])] = &[
        (4, &[1, 3]),
        (6, &[2, 0]),
        (8, &[7, 6, 5, 4]),
        (12, &[8, 10, 9, 11]),
    ];
    for (bidi, uni, local, reset, rounds) in [
        (2, 0, Some(1), false, one),
        (2, 0, None, false, two),
        (0, 2, None, false, two),
        (0, 1, None, true, one),
        (4, 0, None, false, mixed),
    ] {
        let config = Config::new(1 << 20, 1 << 20, bidi, uni);
        let srv_opts = config.try_build().expect("server transport");
        let mut cli_opts = config.try_build().expect("client transport");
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
                let base = if uni == 0 { 0 } else { 2 };
                let payload = if uni == 0 { b"request" } else { b"one-way" };
                let mut opened = 0;
                for &(target, order) in rounds {
                    wait_for(app, bound, WAIT, |mut turn| {
                        assert_live(turn.client(), client, |mut conn| {
                            loop {
                                let result = if uni == 0 {
                                    conn.sender().open_bidi().map(|stream| stream.send())
                                } else {
                                    conn.sender().open_uni()
                                };
                                if opened == target {
                                    assert!(matches!(
                                        (local, result),
                                        (Some(_), Err(Error::Capacity))
                                            | (None, Err(Error::PeerLimit))
                                    ));
                                    if uni == 0 && rounds.len() == 1 {
                                        assert!(matches!(
                                            conn.sender().open_uni(),
                                            Err(Error::PeerLimit)
                                        ));
                                    }
                                    return true;
                                }
                                let stream = match result {
                                    Ok(send) => send,
                                    Err(Error::PeerLimit) if rounds.len() > 1 => return false,
                                    Err(error) => panic!("stream admission: {error:?}"),
                                };
                                assert_eq!(stream.id().get(), opened * 4 + base);
                                if reset {
                                    conn.sender()
                                        .reset(stream, Code::from_u8(0x42), &mut ())
                                        .expect("reset stream");
                                } else {
                                    conn.sender().send(stream, payload).expect("stream input");
                                    conn.sender().finish(stream).expect("finish input");
                                }
                                opened += 1;
                            }
                        })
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
                        .expect("reset delivery turn");
                        continue;
                    }
                    for &ordinal in order {
                        let id = Id::new(ordinal * 4 + base).expect("observed stream number");
                        wait_for(app, bound, WAIT, |mut turn| {
                            assert_live(turn.server(), server, |mut conn| {
                                let recv =
                                    conn.registry().resolve_recv(id).expect("receive direction");
                                let Some(held) = conn.receiver().hold(recv) else {
                                    return false;
                                };
                                assert_eq!(held.release(&mut conn).as_slice(), payload);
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
                                assert_eq!(id.get(), opened * 4 + base);
                                true
                            }
                            Err(Error::PeerLimit) => false,
                            Err(Error::Capacity) if rounds.len() == 1 => false,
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
