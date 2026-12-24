use crate::peer;
use dope::wake;
use dope_manifold::io::{self, Protocol as _};

fn talk<'d>(lane: &mut crate::Dial<'d>, host: &mut crate::Host<'d>, conn: &mut rustls::Connection) {
    for _ in 0..12 {
        use crate::peer::send;
        use std::io::Write;
        lane.wire.input.land(&send(conn));
        lane.step(host);
        let got = peer::read(conn, &lane.wire.output.send(usize::MAX));
        if got == b"ping" {
            return;
        }
        if !conn.is_handshaking() && conn.wants_write() {
            conn.writer().write_all(b"ping").expect("write");
        }
    }
    panic!("no echo");
}

#[test]
fn clear() {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let mut host = pair.host(None);
    host.plain = true;
    let mut lane = crate::Dial::new(&mut host, bell.wake(0), 40_000, crate::Plan::new(4));
    assert!(lane.tls.has_moved(true));
    lane.wire.input.land(b"ping");
    assert_eq!(lane.step(&mut host), io::Step::Rest);
    assert_eq!(lane.wire.output.send(usize::MAX), b"ping");
}

#[test]
fn over() {
    use dope_tls::Line;
    let bell = wake::Bell::new().expect("bell");
    let line = Line::new();
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    let mut lane = crate::Dial::new(&mut host, bell.wake(0), 40_000, crate::Plan::new(4));
    assert!(!lane.tls.has_moved(true));
    talk(&mut lane, &mut host, &mut pair.peer(true));
}

#[test]
fn asks() {
    const ASK: &[u8] = b"\0\0\0\x08\x04\xd2\x16\x2f";
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    for answer in [&b"S"[..], b"N", b"SS", b"E"] {
        let mut host = pair.host(None);
        host.client = host.client.clone().after(ASK, b'S', None);
        let mut lane = crate::Dial::new(&mut host, bell.wake(0), 40_000, crate::Plan::new(4));
        assert_eq!(lane.step(&mut host), io::Step::Read);
        assert_eq!(lane.wire.output.send(usize::MAX), ASK);
        assert_eq!(lane.step(&mut host), io::Step::Read);
        assert_eq!(lane.wire.output.end, 0);
        lane.wire.input.land(answer);
        if answer == b"S" {
            assert_eq!(lane.step(&mut host), io::Step::Read);
            let mut conn = pair.peer(true);
            peer::read(&mut conn, &lane.wire.output.send(usize::MAX));
            talk(&mut lane, &mut host, &mut conn);
        } else {
            use dope_tls::{Error, Fault};
            let Err(Error::Tls(cause)) = lane.run(&mut host) else {
                panic!("{answer:?}")
            };
            assert_eq!(
                Fault::from(&*cause).to_string(),
                "the peer does not speak TLS here"
            );
        }
    }
}

#[test]
fn refused() {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    for (no, plain) in [(Some(b'N'), true), (Some(b'X'), false)] {
        let mut host = pair.host(None);
        host.client = host.client.clone().after(b"TLS?", b'S', no);
        let mut lane = crate::Dial::new(&mut host, bell.wake(0), 40_000, crate::Plan::new(4));
        assert_eq!(lane.step(&mut host), io::Step::Read);
        assert_eq!(lane.wire.output.send(usize::MAX), b"TLS?");
        lane.wire.input.land(b"N");
        assert_eq!(lane.run(&mut host).is_ok(), plain);
        assert_eq!(
            (lane.plan.seen.ready, lane.tls.has_moved(true)),
            (plain, plain)
        );
        if plain {
            use dope_manifold::io::Cause;
            lane.wire.input.land(b"ping");
            assert_eq!(lane.step(&mut host), io::Step::Rest);
            assert_eq!(lane.wire.output.send(usize::MAX), b"ping");
            lane.tls.end(&mut host, Cause::Spare);
            assert_eq!(host.ends, [Cause::Spare]);
        }
    }
}
