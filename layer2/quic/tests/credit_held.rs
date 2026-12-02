pub mod common;

use common::{peer::Config, runtime::gso};
use dope_quic::{
    conn::stream::{Error, Event},
    errors::Code,
};
use std::{num::NonZero, time::Duration};

#[test]
fn held_defers_credit() -> Result<(), common::runtime::Error> {
    let config = Config::new(5, 1 << 20, 8, 8);
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let id = loop {
                let mut turn = app.turn(bound).expect("stream send turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let id = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("server access");
                            let stream = conn.open_bidi().expect("server stream");
                            conn.send(stream.send(), b"abcdefghij")
                                .expect("queued bytes");
                            conn.finish(stream.send()).expect("stream FIN");
                            stream.id()
                        });
                    let _ = turn.finish().expect("finish stream send");
                    break id;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("stream send wait");
            };
            let mut first = Vec::new();
            let mut prefix = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("held prefix turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(id).expect("receive direction");
                            while let Some(held) = conn.hold(recv) {
                                prefix.extend_from_slice(held.as_ref());
                                assert!(prefix.len() <= 5);
                                first.push(held.detach(&mut conn));
                            }
                            assert!(!conn.is_recv_eof(recv));
                        });
                    if prefix.len() == 5 {
                        assert_eq!(prefix, b"abcde");
                        let _ = turn.finish().expect("finish held prefix");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("held prefix wait");
            }
            loop {
                let mut turn = app.turn(bound).expect("held credit release turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(id).expect("receive direction");
                            assert!(conn.hold(recv).is_none());
                            let mut returned = Vec::new();
                            for held in first {
                                let Ok(bytes) = held.release(&mut conn) else {
                                    panic!("original held connection");
                                };
                                returned.extend_from_slice(&bytes);
                            }
                            assert_eq!(returned, b"abcde");
                        });
                    let _ = turn.finish().expect("finish credit release");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("held credit release wait");
            }
            let mut suffix = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("released suffix turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let eof = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(id).expect("receive direction");
                            while let Some(held) = conn.hold(recv) {
                                suffix.extend_from_slice(held.as_ref());
                                let bytes = held.release(&mut conn);
                                assert!(!bytes.is_empty());
                            }
                            conn.is_recv_eof(recv)
                        });
                    if eof {
                        assert_eq!(suffix, b"fghij");
                        let _ = turn.finish().expect("finish released EOF");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("released suffix wait");
            }
        },
    )
}

#[test]
fn split_credit_releases_in_order() -> Result<(), common::runtime::Error> {
    let config = Config::new(10, 10, 8, 1);
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let id = loop {
                let mut turn = app.turn(bound).expect("first batch turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let id = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("server access");
                            let stream = conn.open_uni().expect("server stream");
                            conn.send(stream, b"first").expect("first batch");
                            stream.id()
                        });
                    let _ = turn.finish().expect("finish first batch");
                    break id;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("first batch wait");
            };
            let mut held = Vec::new();
            let mut received = Vec::new();
            for expected in [b"first".as_slice(), b"firstlast!"] {
                loop {
                    let mut turn = app.turn(bound).expect("ordered held turn");
                    if let Some((mut endpoints, step)) = turn.step() {
                        let eof = endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                let recv = conn.resolve_recv(id).expect("receive direction");
                                while let Some(value) = conn.hold(recv) {
                                    received.extend_from_slice(value.as_ref());
                                    assert!(received.len() <= expected.len());
                                    held.push(value.detach(&mut conn));
                                }
                                conn.is_recv_eof(recv)
                            });
                        if received.len() == expected.len() {
                            assert_eq!(received, expected);
                            assert_eq!(eof, expected.len() == 10);
                            if expected.len() == 5 {
                                endpoints
                                    .server
                                    .with_conn(step.now(), server, |connection| {
                                        let mut conn = connection.expect("server access");
                                        let send = conn.resolve_send(id).expect("send direction");
                                        conn.send(send, b"last!").expect("last batch");
                                        conn.finish(send).expect("stream FIN");
                                    });
                            }
                            let _ = turn.finish().expect("finish ordered held observation");
                            break;
                        }
                    }
                    turn.wait(bound, Duration::from_millis(10))
                        .expect("ordered held wait");
                }
            }
            let first = loop {
                let mut turn = app.turn(bound).expect("split credit turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            assert!(matches!(
                                connection.expect("server access").open_uni(),
                                Err(Error::PeerLimit),
                            ));
                        });
                    let first = endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let mut held = held.into_iter();
                            let Ok(value) = held.next().expect("held prefix").rebind(&mut conn)
                            else {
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
                            assert!(
                                conn.is_recv_eof(conn.resolve_recv(id).expect("receive direction"))
                            );
                            first.detach(&mut conn)
                        });
                    let _ = turn.finish().expect("finish tail credit release");
                    break first;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("split credit wait");
            };
            loop {
                let mut turn = app.turn(bound).expect("first credit release turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            assert!(matches!(
                                connection.expect("server access").open_uni(),
                                Err(Error::PeerLimit),
                            ));
                        });
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            if first.release(&mut conn).is_err() {
                                panic!("original credit connection");
                            }
                        });
                    let _ = turn.finish().expect("finish first credit release");
                    break;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("first credit release wait");
            }
            loop {
                let mut turn = app.turn(bound).expect("returned stream count turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let next = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            match connection.expect("server access").open_uni() {
                                Ok(stream) => Some(stream.id()),
                                Err(Error::PeerLimit) => None,
                                Err(error) => panic!("stream admission: {error:?}"),
                            }
                        });
                    if let Some(next) = next {
                        assert_eq!(next.get(), id.get() + 4);
                        let _ = turn.finish().expect("finish returned stream count");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("returned stream count wait");
            }
        },
    )
}

#[test]
fn connection_credit_moves() -> Result<(), common::runtime::Error> {
    let config = Config::new(5, 5, 8, 2);
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let (id, other) = loop {
                let mut turn = app.turn(bound).expect("two streams turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let ids = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("server access");
                            let held = conn.open_uni().expect("held stream");
                            let other = conn.open_uni().expect("progress stream");
                            conn.send(held, b"held!").expect("held batch");
                            (held.id(), other.id())
                        });
                    let _ = turn.finish().expect("finish held batch");
                    break ids;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("two streams wait");
            };
            let mut buffers = Vec::new();
            let mut credits = Vec::new();
            let mut received = 0;
            loop {
                let mut turn = app.turn(bound).expect("connection credit turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(id).expect("held receive direction");
                            while let Some(held) = conn.hold(recv) {
                                let (buffer, credit) = held.into_parts();
                                let end = received + buffer.len();
                                assert_eq!(buffer.as_slice(), &b"held!"[received..end]);
                                received = end;
                                buffers.push(buffer);
                                credits.push(credit.release_conn(&mut conn).detach(&mut conn));
                            }
                        });
                    if received == 5 {
                        endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                let held = conn.resolve_send(id).expect("held send direction");
                                let other = conn.resolve_send(other).expect("other send direction");
                                conn.send(held, b"later").expect("blocked stream bytes");
                                conn.send(other, b"other").expect("progress stream bytes");
                            });
                        let _ = turn.finish().expect("finish connection credit release");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("connection credit wait");
            }
            let mut progress = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("other stream progress turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn
                                .resolve_recv(other)
                                .expect("progress receive direction");
                            while let Some(held) = conn.hold(recv) {
                                progress.extend_from_slice(held.as_ref());
                                held.release(&mut conn);
                            }
                            let recv = conn.resolve_recv(id).expect("held receive direction");
                            assert!(conn.hold(recv).is_none());
                        });
                    if progress.len() == 5 {
                        assert_eq!(progress, b"other");
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                for credit in credits {
                                    if credit.release(&mut conn).is_err() {
                                        panic!("original stream credit connection");
                                    }
                                }
                            });
                        let _ = turn.finish().expect("finish stream credit release");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("other stream progress wait");
            }
            let mut later = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("remaining stream turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(id).expect("receive direction");
                            while let Some(held) = conn.hold(recv) {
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
                        let _ = turn.finish().expect("finish released stream");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("remaining stream wait");
            }
        },
    )
}

#[test]
fn reset_waits_for_credit() -> Result<(), common::runtime::Error> {
    let config = Config::new(5, 5, 8, 1);
    gso::run(
        config.try_build().expect("server options"),
        config.try_build().expect("client options"),
        Duration::from_secs(5),
        |app, server, client, bound| {
            let id = loop {
                let mut turn = app.turn(bound).expect("held reset stream turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let id = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("server access");
                            let send = conn.open_uni().expect("held stream");
                            conn.send(send, b"held!").expect("held bytes");
                            send.id()
                        });
                    let _ = turn.finish().expect("finish held reset stream");
                    break id;
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("held reset stream wait");
            };
            let mut held = Vec::new();
            let mut received = Vec::new();
            let code = Code::from_u8(0x51);
            loop {
                let mut turn = app.turn(bound).expect("held reset input turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(id).expect("receive direction");
                            while let Some(value) = conn.hold(recv) {
                                received.extend_from_slice(value.as_ref());
                                assert!(received.len() <= 5);
                                held.push(value.detach(&mut conn));
                            }
                            if received.len() == 5 {
                                conn.stop(recv, Code::ZERO)
                                    .expect("stop with outstanding credit");
                            }
                        });
                    if received.len() == 5 {
                        assert_eq!(received, b"held!");
                        endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                let mut conn = connection.expect("server access");
                                let send = conn.resolve_send(id).expect("send direction");
                                conn.reset(send, code).expect("local reset");
                            });
                        let _ = turn.finish().expect("finish local reset");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("held reset input wait");
            }
            loop {
                let mut turn = app.turn(bound).expect("reset event turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    if endpoints
                        .client
                        .handler()
                        .streams
                        .iter()
                        .any(|(owner, event)| {
                            *owner == client
                                && matches!(event, Event::Reset { id: actual, error_code }
                                if *actual == id && *error_code == code)
                        })
                    {
                        endpoints
                            .server
                            .with_conn(step.now(), server, |connection| {
                                assert!(matches!(
                                    connection.expect("server access").open_uni(),
                                    Err(Error::PeerLimit),
                                ));
                            });
                        endpoints
                            .client
                            .with_conn(step.now(), client, |connection| {
                                let mut conn = connection.expect("client access");
                                let mut returned = Vec::new();
                                for value in held {
                                    let Ok(bytes) = value.release(&mut conn) else {
                                        panic!("held credit survives reset");
                                    };
                                    returned.extend_from_slice(&bytes);
                                }
                                assert_eq!(returned, b"held!");
                            });
                        let _ = turn.finish().expect("finish reset credit release");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("reset event wait");
            }
            let next = loop {
                let mut turn = app.turn(bound).expect("replacement admission turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    let next = endpoints
                        .server
                        .with_conn(step.now(), server, |connection| {
                            let mut conn = connection.expect("server access");
                            match conn.open_uni() {
                                Ok(send) => {
                                    conn.send(send, b"next!").expect("replacement bytes");
                                    Some(send.id())
                                }
                                Err(Error::PeerLimit) => None,
                                Err(error) => panic!("replacement admission: {error:?}"),
                            }
                        });
                    if let Some(next) = next {
                        let _ = turn.finish().expect("finish replacement admission");
                        break next;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("replacement admission wait");
            };
            let mut next_bytes = Vec::new();
            loop {
                let mut turn = app.turn(bound).expect("replacement receive turn");
                if let Some((mut endpoints, step)) = turn.step() {
                    endpoints
                        .client
                        .with_conn(step.now(), client, |connection| {
                            let mut conn = connection.expect("client access");
                            let recv = conn.resolve_recv(next).expect("receive direction");
                            while let Some(value) = conn.hold(recv) {
                                next_bytes.extend_from_slice(value.as_ref());
                                value.release(&mut conn);
                            }
                        });
                    if next_bytes.len() == 5 {
                        assert_eq!(next_bytes, b"next!");
                        let _ = turn.finish().expect("finish reused receive slot");
                        break;
                    }
                }
                turn.wait(bound, Duration::from_millis(10))
                    .expect("replacement receive wait");
            }
        },
    )
}
