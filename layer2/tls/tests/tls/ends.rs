use crate::peer;
use dope::wake;
use dope_manifold::io::{self, Protocol as _};
use std::io::Write as _;

#[test]
fn notify() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    row.step(&mut host);
    assert!(!row.plan.seen.ended);
    conn.send_close_notify();
    row.wire.input.land(&peer::send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Close);
    assert!(row.plan.seen.ended);
}

#[test]
fn cut() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, _) = crate::open(&bell, &line, &peer::Pair::aes());
    row.wire.input.ended = true;
    row.step(&mut host);
    assert!(!row.plan.seen.ended);
}

#[test]
fn closes() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    for fin in [true, false] {
        for full in [true, false] {
            let (mut host, mut row, mut conn) = crate::open(&bell, &line, &pair);
            row.plan.fin = fin;
            row.plan.close = !fin;
            if full {
                row.wire.output.end = 65536;
                assert_eq!(row.step(&mut host), io::Step::Room);
                row.wire.output.send(65536);
            }
            row.step(&mut host);
            if fin {
                assert!(row.wire.output.fin);
                row.plan.close = true;
                assert_eq!(row.step(&mut host), io::Step::Close);
            }
            let bytes = row.wire.output.send(65536);
            assert_eq!(peer::sizes(&bytes), [19]);
            conn.read_tls(&mut &bytes[..]).expect("notify");
            assert!(conn.process_new_packets().expect("alert").peer_has_closed());
        }
    }
}

#[test]
fn inbound() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    row.plan.fin = true;
    row.step(&mut host);
    assert!(row.wire.output.fin);
    peer::read(&mut conn, &row.wire.output.send(65536));
    row.plan.size = 6;
    for n in 0..3 {
        conn.refresh_traffic_keys().expect("update");
        conn.writer().write_all(&[n]).expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), io::Step::Read);
        assert_eq!(row.plan.seen.data.len(), n as usize + 1);
    }
}

#[test]
fn plain() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    row.wire.input.land(b"GET / HTTP/1.1");
    assert_eq!(row.step(&mut host), io::Step::Close);
    row.tls.end(&mut host, io::Cause::Done);
    assert!(host.ends.is_empty());
    assert_eq!(host.broken, ["the peer does not speak TLS here"]);
}

#[test]
fn limit() {
    use dope::timer::{Due, Span};
    let bell = wake::Bell::new().expect("bell");
    let mut line = dope_tls::Line::new();
    assert_eq!(line.limit, Span::ms(10_000));
    line.limit = Span::ms(3_000);
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    let said = row.run(&mut host).expect("turn");
    assert_eq!(
        (said.pause.step, said.pause.due),
        (io::Step::Rest, Due::NONE)
    );
    let mut conn = pair.peer(false);
    let hello = peer::send(&mut conn);
    let end = row.wire.now.after(Span::ms(3_000));
    for part in [&hello[..3], &hello[3..90], &hello[90..]] {
        row.wire.input.land(part);
        let said = row.run(&mut host).expect("turn");
        assert_eq!((said.pause.step, said.pause.due), (io::Step::Read, end));
    }
    peer::read(&mut conn, &row.wire.output.send(65536));
    row.wire.input.land(&peer::send(&mut conn));
    let said = row.run(&mut host).expect("turn");
    assert_eq!(
        (said.pause.step, said.pause.due),
        (io::Step::Rest, Due::NONE)
    );
    assert!(row.tls.late(None).is_continue());
    assert_eq!(row.step(&mut host), io::Step::Close);
    assert_eq!(peer::sizes(&row.wire.output.send(65536)).last(), Some(&19));
    row.tls.end(&mut host, io::Cause::Done);
    assert_eq!(host.ends, [io::Cause::Late]);
    assert!(host.broken.is_empty());
}

/// what the host of a client hears that does not take the certificate
pub(crate) fn hears(pair: &peer::Pair) -> Vec<String> {
    use crate::Dial;
    let bell = wake::Bell::new().expect("bell");
    let mut host = pair.host(None);
    let mut row = Dial::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    let mut conn = pair.peer(true);
    row.step(&mut host);
    peer::read(&mut conn, &row.wire.output.send(65536));
    row.wire.input.land(&peer::send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Room);
    assert!(row.wire.output.end > 0);
    let Err(error) = row.run(&mut host) else {
        panic!("trusted")
    };
    row.tls.end(&mut host, io::Cause::Protocol(error));
    host.broken
}

#[test]
fn faults() {
    let mut pair = peer::Pair::aes();
    pair.client = dope_tls::Client::config(dope_tls::Trust::roots(None).expect("roots"), &[], None)
        .expect("client");
    assert_eq!(
        hears(&pair),
        ["the certificate is signed by nobody we trust"]
    );
}

#[test]
fn distrust() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let mut pair = peer::Pair::aes();
    pair.client = dope_tls::Client::config(dope_tls::Trust::roots(None).expect("roots"), &[], None)
        .expect("client");
    let mut host = pair.host(Some(&line));
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    let mut conn = pair.peer(false);
    row.wire.input.land(&peer::send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Read);
    let bytes = row.wire.output.send(65536);
    conn.read_tls(&mut &bytes[..]).expect("wire");
    assert!(conn.process_new_packets().is_err());
    row.wire.input.land(&peer::send(&mut conn));
    let Err(error) = row.run(&mut host) else {
        panic!("refused")
    };
    row.tls.end(&mut host, io::Cause::Protocol(error));
    let told = "the peer does not trust who signed our certificate";
    assert_eq!(host.broken, [told]);
    for cause in [io::Cause::Late, io::Cause::Peer] {
        host.broken.clear();
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        row.wire
            .input
            .land(&peer::send(&mut pair.peer(false))[..90]);
        row.step(&mut host);
        row.tls.end(&mut host, cause);
        assert!(host.broken.is_empty());
    }
}

#[test]
fn last() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, _) = crate::open(&bell, &line, &peer::Pair::aes());
    row.plan.fin = true;
    row.plan.close = true;
    row.wire.output.end = 65536 - 5;
    assert_eq!(row.step(&mut host), io::Step::Room);
    row.wire.output.send(65536);
    assert_eq!(row.step(&mut host), io::Step::Close);
    assert_eq!(peer::sizes(&row.wire.output.send(65536)), [19]);
    assert_eq!(row.plan.seen.closed, 1);
}

#[test]
fn partial() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    row.plan.need = 10;
    conn.writer().write_all(b"half").expect("half");
    conn.send_close_notify();
    row.wire.input.land(&peer::send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Close);
    assert_eq!(peer::sizes(&row.wire.output.send(65536)), [19]);
    row.tls.end(&mut host, io::Cause::Done);
    assert_eq!(host.ends, [io::Cause::Peer]);
}

#[test]
fn told() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, _) = crate::open(&bell, &line, &peer::Pair::aes());
    assert!(row.tls.late(None).is_continue());
    assert_eq!(row.step(&mut host), io::Step::Close);
    row.tls.end(&mut host, io::Cause::Spare);
    assert_eq!(host.ends, [io::Cause::Spare]);
}

/// how a guest behaves
#[derive(Clone, Copy, Debug)]
enum Guest {
    Plain,
    Refuses,
    Slow,
    Leaves,
    Silent,
    Comes,
}

/// the log hears of who has begun a handshake and does not get in, and of nobody else
#[test]
fn missed() {
    use dope_manifold::io::Origin;
    use std::net::SocketAddr;
    let bell = wake::Bell::new().expect("bell");
    let from: SocketAddr = "192.0.2.7:4433".parse().expect("an address");
    let from = Origin {
        door: 0,
        peer: Some((&from).into()),
        alpn: None,
        leaf: None,
    };
    for (guest, why) in [
        (Guest::Plain, Some("the peer does not speak TLS here")),
        (
            Guest::Refuses,
            Some("the peer does not trust who signed our certificate"),
        ),
        (Guest::Slow, Some("its handshake did not end in time")),
        (Guest::Leaves, None),
        (Guest::Silent, None),
        (Guest::Comes, None),
    ] {
        use dope_test::Told;
        use dope_tls::Wire;
        let line = dope_tls::Line::new();
        let mut pair = peer::Pair::aes();
        if let Guest::Refuses = guest {
            let roots = dope_tls::Trust::roots(None).expect("roots");
            pair.client = dope_tls::Client::config(roots, &[], None).expect("client");
        }
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        row.tls = Wire::open(&mut host, &mut row.plan, from);
        let mut conn = pair.peer(false);
        let cause = match guest {
            Guest::Plain => {
                row.wire.input.land(b"GET / HTTP/1.1");
                assert_eq!(row.step(&mut host), io::Step::Close);
                io::Cause::Done
            }
            Guest::Refuses => {
                row.wire.input.land(&peer::send(&mut conn));
                assert_eq!(row.step(&mut host), io::Step::Read);
                let bytes = row.wire.output.send(65536);
                conn.read_tls(&mut &bytes[..]).expect("wire");
                assert!(conn.process_new_packets().is_err());
                row.wire.input.land(&peer::send(&mut conn));
                let Err(error) = row.run(&mut host) else {
                    panic!("trusted")
                };
                io::Cause::Protocol(error)
            }
            Guest::Slow | Guest::Leaves => {
                row.wire.input.land(&peer::send(&mut conn)[..90]);
                assert_eq!(row.step(&mut host), io::Step::Read);
                if let Guest::Slow = guest {
                    assert!(row.tls.late(None).is_break());
                    io::Cause::Late
                } else {
                    io::Cause::Peer
                }
            }
            Guest::Silent => {
                assert_eq!(row.step(&mut host), io::Step::Rest);
                io::Cause::Late
            }
            Guest::Comes => {
                row.shake(&mut host, &mut conn);
                io::Cause::Done
            }
        };
        row.tls.end(&mut host, cause);
        let line = |why| format!("warn TLS: a guest did not get in, from 192.0.2.7: {why}");
        assert_eq!(Told::said(), Vec::from_iter(why.map(line)), "{guest:?}");
    }
}
