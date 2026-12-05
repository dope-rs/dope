use crate::assert_live;
use crate::common::suite::drive::{Step, once, until};
use crate::common::suite::drive::{WAIT, run, wait_for};
use crate::common::{
    peer::Config,
    runtime::{self, gso},
};
use dope_quic::{
    conn::stream::{Error, Event},
    errors::Code,
};
use std::ops::ControlFlow;
use std::{num::NonZero, time::Duration};

#[test]
fn held_defers_credit() -> Result<(), runtime::Error> {
    let config = Config::new(5, 1 << 20, 8, 8);
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let id = once(app, bound, WAIT, |mut turn| {
                assert_live(turn.server(), server, |mut conn| {
                    let stream = conn.sender().open_bidi().expect("server stream");
                    conn.sender()
                        .send(stream.send(), b"abcdefghij")
                        .expect("queued bytes");
                    conn.sender().finish(stream.send()).expect("stream FIN");
                    stream.id()
                })
            })
            .expect("stream send");
            let mut first = Vec::new();
            let mut prefix = Vec::new();
            wait_for(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn.registry().resolve_recv(id).expect("receive direction");
                    while let Some(held) = conn.receiver().hold(recv) {
                        prefix.extend_from_slice(held.as_ref());
                        assert!(prefix.len() <= 5);
                        first.push(held.detach(&mut conn));
                    }
                    assert!(!conn.registry().is_recv_eof(recv));
                });
                if prefix.len() == 5 {
                    assert_eq!(prefix, b"abcde");
                    return true;
                }
                false
            })
            .expect("held prefix");
            once(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn.registry().resolve_recv(id).expect("receive direction");
                    assert!(conn.receiver().hold(recv).is_none());
                    let mut returned = Vec::new();
                    for held in first {
                        let Ok(bytes) = held.release(&mut conn) else {
                            panic!("original held connection");
                        };
                        returned.extend_from_slice(&bytes);
                    }
                    assert_eq!(returned, b"abcde");
                });
            })
            .expect("held credit release");
            let mut suffix = Vec::new();
            wait_for(app, bound, WAIT, |mut turn| {
                let eof = assert_live(turn.client(), client, |mut conn| {
                    let recv = conn.registry().resolve_recv(id).expect("receive direction");
                    while let Some(held) = conn.receiver().hold(recv) {
                        suffix.extend_from_slice(held.as_ref());
                        let bytes = held.release(&mut conn);
                        assert!(!bytes.is_empty());
                    }
                    conn.registry().is_recv_eof(recv)
                });
                if eof {
                    assert_eq!(suffix, b"fghij");
                    return true;
                }
                false
            })
            .expect("released suffix");
        },
    )
}

#[test]
fn split_credit_order() -> Result<(), runtime::Error> {
    let config = Config::new(10, 10, 8, 1);
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let id = once(app, bound, WAIT, |mut turn| {
                assert_live(turn.server(), server, |mut conn| {
                    let stream = conn.sender().open_uni().expect("server stream");
                    conn.sender().send(stream, b"first").expect("first batch");
                    stream.id()
                })
            })
            .expect("first batch");
            let mut held = Vec::new();
            let mut received = Vec::new();
            for expected in [b"first".as_slice(), b"firstlast!"] {
                wait_for(app, bound, WAIT, |mut turn| {
                    let eof = assert_live(turn.client(), client, |mut conn| {
                        let recv = conn.registry().resolve_recv(id).expect("receive direction");
                        while let Some(value) = conn.receiver().hold(recv) {
                            received.extend_from_slice(value.as_ref());
                            assert!(received.len() <= expected.len());
                            held.push(value.detach(&mut conn));
                        }
                        conn.registry().is_recv_eof(recv)
                    });
                    if received.len() == expected.len() {
                        assert_eq!(received, expected);
                        assert_eq!(eof, expected.len() == 10);
                        if expected.len() == 5 {
                            assert_live(turn.server(), server, |mut conn| {
                                let send =
                                    conn.registry().resolve_send(id).expect("send direction");
                                conn.sender().send(send, b"last!").expect("last batch");
                                conn.sender().finish(send).expect("stream FIN");
                            });
                        }
                        return true;
                    }

                    false
                })
                .expect("ordered held");
            }
            let first = once(app, bound, WAIT, |Step(mut peers, step)| {
                peers.server.connections(step.now()).run(server, |conn| {
                    assert!(matches!(
                        conn.expect("server access").1.sender().open_uni(),
                        Err(Error::PeerLimit),
                    ));
                });
                let first =
                    assert_live(peers.client.connections(step.now()), client, |mut conn| {
                        let mut held = held.into_iter();
                        let Ok(value) = held.next().expect("held prefix").rebind(&mut conn) else {
                            panic!("original held connection");
                        };
                        let (mut bytes, mut credit) = value.into_parts();
                        for value in held {
                            let Ok(value) = value.rebind(&mut conn) else {
                                panic!("original held connection");
                            };
                            let (part, tail) = value.into_parts();
                            bytes.extend_from_slice(&part);
                            assert!(credit.try_merge(tail).is_ok());
                        }
                        assert_eq!(bytes, b"firstlast!");
                        assert_eq!(credit.len(), 10);
                        assert!(
                            credit
                                .take_prefix(NonZero::new(11).expect("nonzero"))
                                .is_none()
                        );
                        assert_eq!(credit.len(), 10);
                        let mut prefix = credit
                            .take_prefix(NonZero::new(7).expect("nonzero"))
                            .expect("seven byte prefix");
                        assert_eq!(prefix.len(), 7);
                        assert_eq!(credit.len(), 3);
                        let first = prefix
                            .take_prefix(NonZero::new(5).expect("nonzero"))
                            .expect("first batch credit");
                        let tail = credit
                            .take_prefix(NonZero::new(3).expect("nonzero"))
                            .expect("three byte tail");
                        assert!(credit.is_empty());
                        assert!(credit.take_prefix(NonZero::<usize>::MIN).is_none());
                        assert!(prefix.try_merge(tail).is_ok());
                        assert_eq!(prefix.len(), 5);
                        prefix.release(&mut conn);
                        credit.release_conn(&mut conn).release(&mut conn);
                        assert!(conn.registry().is_recv_eof(
                            conn.registry().resolve_recv(id).expect("receive direction")
                        ));
                        first.detach(&mut conn)
                    });
                first
            })
            .expect("split credit");
            once(app, bound, WAIT, |Step(mut peers, step)| {
                peers.server.connections(step.now()).run(server, |conn| {
                    assert!(matches!(
                        conn.expect("server access").1.sender().open_uni(),
                        Err(Error::PeerLimit),
                    ));
                });
                assert_live(peers.client.connections(step.now()), client, |mut conn| {
                    if first.release(&mut conn).is_err() {
                        panic!("original credit connection");
                    }
                });
            })
            .expect("first credit release");
            until(app, bound, WAIT, |Step(mut peers, step)| {
                let next = peers.server.connections(step.now()).run(server, |conn| {
                    match conn.expect("server access").1.sender().open_uni() {
                        Ok(stream) => Some(stream.id()),
                        Err(Error::PeerLimit) => None,
                        Err(error) => panic!("stream admission: {error:?}"),
                    }
                });
                let next = next?;
                assert_eq!(next.get(), id.get() + 4);
                Some(())
            })
            .expect("returned stream count");
        },
    )
}

#[test]
fn connection_credit_moves() -> Result<(), runtime::Error> {
    let config = Config::new(5, 5, 8, 2);
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let (id, other) = once(app, bound, WAIT, |mut turn| {
                assert_live(turn.server(), server, |mut conn| {
                    let held = conn.sender().open_uni().expect("held stream");
                    let other = conn.sender().open_uni().expect("progress stream");
                    conn.sender().send(held, b"held!").expect("held batch");
                    (held.id(), other.id())
                })
            })
            .expect("two streams");
            let mut buffers = Vec::new();
            let mut credits = Vec::new();
            let mut received = 0;
            wait_for(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn
                        .registry()
                        .resolve_recv(id)
                        .expect("held receive direction");
                    while let Some(held) = conn.receiver().hold(recv) {
                        let (buffer, credit) = held.into_parts();
                        let end = received + buffer.len();
                        assert_eq!(buffer.as_slice(), &b"held!"[received..end]);
                        received = end;
                        buffers.push(buffer);
                        credits.push(credit.release_conn(&mut conn).detach(&mut conn));
                    }
                });
                if received == 5 {
                    assert_live(turn.server(), server, |mut conn| {
                        let held = conn
                            .registry()
                            .resolve_send(id)
                            .expect("held send direction");
                        let other = conn
                            .registry()
                            .resolve_send(other)
                            .expect("other send direction");
                        conn.sender()
                            .send(held, b"later")
                            .expect("blocked stream bytes");
                        conn.sender()
                            .send(other, b"other")
                            .expect("progress stream bytes");
                    });
                    return true;
                }
                false
            })
            .expect("connection credit");
            let mut progress = Vec::new();
            run(app, bound, WAIT, credits, |credits, mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn
                        .registry()
                        .resolve_recv(other)
                        .expect("progress receive direction");
                    while let Some(held) = conn.receiver().hold(recv) {
                        progress.extend_from_slice(held.as_ref());
                        held.release(&mut conn);
                    }
                    let recv = conn
                        .registry()
                        .resolve_recv(id)
                        .expect("held receive direction");
                    assert!(conn.receiver().hold(recv).is_none());
                });
                if progress.len() == 5 {
                    assert_eq!(progress, b"other");
                    assert_live(turn.client(), client, |mut conn| {
                        for credit in credits {
                            if credit.release(&mut conn).is_err() {
                                panic!("original stream credit connection");
                            }
                        }
                    });
                    return ControlFlow::Break(());
                }

                ControlFlow::Continue(credits)
            })
            .expect("other stream progress");
            let mut later = Vec::new();
            wait_for(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn.registry().resolve_recv(id).expect("receive direction");
                    while let Some(held) = conn.receiver().hold(recv) {
                        later.extend_from_slice(held.as_ref());
                        held.release(&mut conn);
                    }
                });
                if later.len() == 5 {
                    assert_eq!(later, b"later");
                    assert!(
                        buffers
                            .iter()
                            .flatten()
                            .copied()
                            .eq(b"held!".iter().copied())
                    );
                    return true;
                }
                false
            })
            .expect("remaining stream");
        },
    )
}

#[test]
fn reset_waits_for_credit() -> Result<(), runtime::Error> {
    let config = Config::new(5, 5, 8, 1);
    gso::Pair::try_run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let id = once(app, bound, WAIT, |mut turn| {
                assert_live(turn.server(), server, |mut conn| {
                    let send = conn.sender().open_uni().expect("held stream");
                    conn.sender().send(send, b"held!").expect("held bytes");
                    send.id()
                })
            })
            .expect("held reset stream");
            let mut held = Vec::new();
            let mut received = Vec::new();
            let code = Code::from_u8(0x51);
            wait_for(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn.registry().resolve_recv(id).expect("receive direction");
                    while let Some(value) = conn.receiver().hold(recv) {
                        received.extend_from_slice(value.as_ref());
                        assert!(received.len() <= 5);
                        held.push(value.detach(&mut conn));
                    }
                    if received.len() == 5 {
                        conn.sender()
                            .stop(recv, Code::ZERO)
                            .expect("stop with outstanding credit");
                    }
                });
                if received.len() == 5 {
                    assert_eq!(received, b"held!");
                    assert_live(turn.server(), server, |mut conn| {
                        let send = conn.registry().resolve_send(id).expect("send direction");
                        conn.sender()
                            .reset(send, code, &mut ())
                            .expect("local reset");
                    });
                    return true;
                }
                false
            })
            .expect("held reset input");
            run(app, bound, WAIT, held, |held, Step(mut peers, step)| {
                if peers.client.handler().streams.iter().any(|(owner, event)| {
                    *owner == client
                        && matches!(event, Event::Reset { id: actual, error_code }
                            if *actual == id && *error_code == code)
                }) {
                    peers.server.connections(step.now()).run(server, |conn| {
                        assert!(matches!(
                            conn.expect("server access").1.sender().open_uni(),
                            Err(Error::PeerLimit),
                        ));
                    });
                    assert_live(peers.client.connections(step.now()), client, |mut conn| {
                        let mut returned = Vec::new();
                        for value in held {
                            let Ok(bytes) = value.release(&mut conn) else {
                                panic!("held credit survives reset");
                            };
                            returned.extend_from_slice(&bytes);
                        }
                        assert_eq!(returned, b"held!");
                    });
                    return ControlFlow::Break(());
                }
                ControlFlow::Continue(held)
            })
            .expect("reset event");
            let next = until(app, bound, WAIT, |mut turn| {
                assert_live(turn.server(), server, |mut conn| {
                    match conn.sender().open_uni() {
                        Ok(send) => {
                            conn.sender()
                                .send(send, b"next!")
                                .expect("replacement bytes");
                            Some(send.id())
                        }
                        Err(Error::PeerLimit) => None,
                        Err(error) => panic!("replacement admission: {error:?}"),
                    }
                })
            })
            .expect("replacement admission");
            let mut next_buf = Vec::new();
            wait_for(app, bound, WAIT, |mut turn| {
                assert_live(turn.client(), client, |mut conn| {
                    let recv = conn
                        .registry()
                        .resolve_recv(next)
                        .expect("receive direction");
                    while let Some(value) = conn.receiver().hold(recv) {
                        next_buf.extend_from_slice(value.as_ref());
                        value.release(&mut conn);
                    }
                });
                if next_buf.len() == 5 {
                    assert_eq!(next_buf, b"next!");
                    return true;
                }
                false
            })
            .expect("replacement receive");
        },
    )
}
