use crate::peer;
use dope::wake;
use dope_manifold::io;
use std::{fmt, io::Write as _};

fn check<'d, T>(bell: &'d wake::Bell, line: Option<&'d dope_tls::Line<'d>>)
where
    T: io::Protocol<'d, Host = crate::Host<'d>, Hold = crate::Plan, Load = Vec<u8>>,
    T::Error: fmt::Debug,
{
    use rustls::crypto::aws_lc_rs::ALL_CIPHER_SUITES;
    for &suite in ALL_CIPHER_SUITES {
        use crate::Row;
        let pair = peer::Pair::new(suite, None);
        let mut host = pair.host(line);
        let mut conn = pair.peer(line.is_none());
        let mut row = Row::<T>::new(&mut host, bell.wake(0), 120000, crate::Plan::new(0));
        row.shake(&mut host, &mut conn);
        for size in [
            0usize, 1, 15, 16, 17, 255, 16383, 16384, 16385, 40000, 100000,
        ] {
            let data: Vec<_> = (0..size).map(|n| n as u8).collect();
            for cut in [usize::MAX, 1, 5, 21, 1000, 16405, 16406, 16407] {
                if cut == 1 && size > 300 {
                    continue;
                }
                row.plan = crate::Plan::new(size);
                conn.writer().write_all(&data).expect("write");
                for bytes in peer::send(&mut conn).chunks(cut) {
                    row.wire.input.land(bytes);
                    row.step(&mut host);
                }
                let reply = row.wire.output.send(usize::MAX);
                assert!(peer::sizes(&reply).len() <= size.div_ceil(16384) + 1);
                assert_eq!(peer::read(&mut conn, &reply), data);
            }
        }
    }
}

#[test]
fn echo() {
    use dope_tls::Server;
    let bell = wake::Bell::new().expect("bell");
    check::<dope_tls::Wire<Server, crate::Echo>>(&bell, Some(&dope_tls::Line::new()));
}

#[test]
fn dials() {
    use dope_tls::Client;
    check::<dope_tls::Wire<Client, crate::Echo>>(&wake::Bell::new().expect("bell"), None);
}

#[test]
fn behind() {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let line = dope_tls::Line::new();
    let mut host = pair.host(Some(&line));
    let mut conn = pair.peer(false);
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    row.wire.input.land(&peer::send(&mut conn));
    row.step(&mut host);
    peer::read(&mut conn, &row.wire.output.send(usize::MAX));
    assert!(conn.wants_write());
    conn.writer().write_all(b"now").expect("write");
    row.wire.input.land(&peer::send(&mut conn));
    row.step(&mut host);
    assert_eq!(
        peer::read(&mut conn, &row.wire.output.send(usize::MAX)),
        b"now"
    );
}

#[test]
fn joins() {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let line = dope_tls::Line::new();
    let mut host = pair.host(Some(&line));
    let mut conn = pair.peer(false);
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    row.shake(&mut host, &mut conn);
    row.plan.need = 60000;
    let data: Vec<_> = (0..60000).map(|n| n as u8).collect();
    let mut at = 0;
    for count in [
        9000, 1, 2, 3, 5, 7, 90, 512, 1000, 8000, 9000, 9000, 9000, 9000, 9000,
    ] {
        let end = (at + count).min(data.len());
        conn.writer().write_all(&data[at..end]).expect("write");
        at = end;
        row.wire.input.land(&peer::send(&mut conn));
        row.step(&mut host);
        assert!(row.wire.input.left().len() <= at + 1024);
    }
    assert_eq!(row.plan.seen.data, data);
    assert_eq!(row.plan.seen.sizes.last(), Some(&60000));
}

/// record sizes of an answer, and the extra turns it took
fn load(size: usize, take: usize) -> (Vec<usize>, usize) {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let line = dope_tls::Line::new();
    let mut host = pair.host(Some(&line));
    let mut conn = pair.peer(false);
    let mut row = crate::Accept::new(&mut host, bell.wake(0), size, crate::Plan::new(0));
    row.shake(&mut host, &mut conn);
    row.plan.head = 40;
    row.plan.size = 100040;
    let data: Vec<_> = (0..100040).map(|n| n as u8).collect();
    conn.writer().write_all(&data).expect("write");
    for chunk in peer::send(&mut conn).chunks(40000) {
        row.wire.input.land(chunk);
        row.step(&mut host);
    }
    let mut reply = Vec::new();
    while row.plan.seen.sent < data.len() {
        assert_ne!(row.wire.output.end, 0);
        reply.extend(row.wire.output.send(take));
        row.step(&mut host);
    }
    reply.extend(row.wire.output.send(usize::MAX));
    assert_eq!(peer::read(&mut conn, &reply), data);
    let seen = row.plan.seen.sizes.iter().rev();
    let turns = seen.take_while(|size| **size == 0).count();
    (peer::sizes(&reply), turns)
}

#[test]
fn pours() {
    let (records, turns) = load(120000, usize::MAX);
    assert_eq!(records, [16401, 16401, 16401, 16401, 16401, 16401, 1753]);
    assert_eq!(turns, 0);
}

#[test]
fn room() {
    assert_eq!(load(16444, usize::MAX).0.len(), 7);
    assert!(load(16444, 1000).0.len() > 7);
}

#[test]
fn alpn() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    for name in [None, Some(&b"h2"[..]), Some(b"http/1.1")] {
        use rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
        let suite = TLS13_AES_128_GCM_SHA256;
        let pair = peer::Pair::new(suite, name);
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        row.shake(&mut host, &mut pair.peer(false));
        assert_eq!(row.plan.seen.alpn.as_deref(), name);
    }
}
