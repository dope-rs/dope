mod border;

use crate::peer;
use aws_lc_rs::aead;
use dope::wake;
use dope_manifold::io::{self, Protocol as _};
use std::io::Write as _;

#[test]
fn update() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    for n in 0..40 {
        conn.refresh_traffic_keys().expect("update");
        conn.writer().write_all(&[n]).expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        row.step(&mut host);
        let bytes = row.wire.output.send(65536);
        assert_eq!(peer::sizes(&bytes), [22, 18]);
        assert_eq!(peer::read(&mut conn, &bytes), [n]);
    }
}

/// a requested key update that has no room to go out does not stop input
#[test]
fn owed() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    let full = row.wire.output.bytes.len() as u32;
    row.plan.size = 11;
    for (n, end) in [(1, full), (2, full - 20)] {
        row.wire.output.end = end;
        conn.refresh_traffic_keys().expect("update");
        conn.writer().write_all(&[n]).expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), io::Step::Again(io::Why::Room));
        assert_eq!(
            row.plan.seen.data,
            [1, 2][..usize::from(n)],
            "nobody listens"
        );
        assert_eq!(row.wire.output.end, end, "nothing under the old key");
    }
    for _ in 0..8 {
        conn.writer().write_all(&[3]).expect("data");
    }
    row.wire.input.land(&peer::send(&mut conn));
    for (count, why) in [
        (6, io::Why::Spent),
        (10, io::Why::Spent),
        (10, io::Why::Room),
    ] {
        row.wire.units = 3;
        assert_eq!(row.step(&mut host), io::Step::Again(why));
        assert_eq!(row.plan.seen.data.len(), count);
    }
    row.wire.output.end = 0;
    row.wire.units = 3;
    assert_eq!(row.step(&mut host), io::Step::Read);
    let bytes = row.wire.output.send(65536);
    assert_eq!(peer::sizes(&bytes), [22]);
    assert_eq!(peer::read(&mut conn, &bytes), []);
    conn.writer().write_all(&[4]).expect("data");
    row.wire.input.land(&peer::send(&mut conn));
    row.step(&mut host);
    let bytes = row.wire.output.send(65536);
    assert_eq!(peer::read(&mut conn, &bytes).len(), 11);
}

pub(super) fn short(suite: rustls::SupportedCipherSuite) -> rustls::SupportedCipherSuite {
    use rustls::{CipherSuiteCommon, Tls12CipherSuite};
    match suite {
        rustls::SupportedCipherSuite::Tls13(s) => {
            use rustls::Tls13CipherSuite;
            rustls::SupportedCipherSuite::Tls13(Box::leak(Box::new(Tls13CipherSuite {
                common: CipherSuiteCommon {
                    confidentiality_limit: 80,
                    ..s.common
                },
                ..*s
            })))
        }
        rustls::SupportedCipherSuite::Tls12(s) => {
            rustls::SupportedCipherSuite::Tls12(Box::leak(Box::new(Tls12CipherSuite {
                common: CipherSuiteCommon {
                    confidentiality_limit: 80,
                    ..s.common
                },
                ..*s
            })))
        }
    }
}

#[test]
fn spent() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, TLS13_AES_128_GCM_SHA256,
    };
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    for suite in [
        TLS13_AES_128_GCM_SHA256,
        TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256,
    ] {
        let limited = peer::Pair::new(short(suite), None);
        let (mut host, mut row, mut conn) = crate::open(&bell, &line, &limited);
        let mut renewed = false;
        for n in 0..40 {
            conn.writer().write_all(&[n]).expect("write");
            row.wire.input.land(&peer::send(&mut conn));
            if suite.tls13().is_none() && n == 15 {
                use dope_tls::Error;
                assert!(matches!(row.run(&mut host), Err(Error::Tls(()))));
                assert_eq!(row.wire.output.end, 0);
                renewed = true;
                break;
            }
            row.step(&mut host);
            let bytes = row.wire.output.send(65536);
            renewed |= peer::sizes(&bytes).len() == 2;
            assert_eq!(peer::read(&mut conn, &bytes), [n]);
        }
        assert!(renewed);
    }
}

#[test]
fn tickets() {
    use rustls::HandshakeKind;
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let mut host = pair.host(None);
    for kind in [HandshakeKind::Full, HandshakeKind::Resumed] {
        let mut row = crate::Dial::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let mut conn = pair.peer(true);
        row.shake(&mut host, &mut conn);
        assert_eq!(conn.handshake_kind(), Some(kind));
    }
}

fn key((seq, secret): (u64, rustls::ConnectionTrafficSecrets)) -> (aead::LessSafeKey, u128) {
    use aws_lc_rs::aead::{AES_128_GCM, UnboundKey};
    let rustls::ConnectionTrafficSecrets::Aes128Gcm { key, iv } = secret else {
        panic!("AES")
    };
    let key = UnboundKey::new(&AES_128_GCM, key.as_ref()).expect("key");
    let mut bytes = [0; 16];
    bytes[4..].copy_from_slice(iv.as_ref());
    (
        aead::LessSafeKey::new(key),
        u128::from_be_bytes(bytes) ^ u128::from(seq),
    )
}

fn nonce(bits: u128) -> aead::Nonce {
    aead::Nonce::try_assume_unique_for_key(&bits.to_be_bytes()[4..]).expect("nonce")
}

#[test]
fn refuses() {
    use rustls::AlertDescription;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    for (raw, parts, alert) in [
        (
            &[20, 3, 3, 0, 1, 1][..],
            vec![],
            AlertDescription::UnexpectedMessage,
        ),
        (&[23, 3, 3, 65, 1], vec![], AlertDescription::RecordOverflow),
        (
            &[
                23, 3, 3, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ],
            vec![],
            AlertDescription::BadRecordMac,
        ),
        (&[], vec![&[0, 0][..]], AlertDescription::UnexpectedMessage),
        (&[], vec![&[21]], AlertDescription::UnexpectedMessage),
        (
            &[],
            vec![&[24, 0, 22], &[1, 0, 21]],
            AlertDescription::UnexpectedMessage,
        ),
        (
            &[],
            vec![&[24, 0, 0, 1, 0, 24, 0, 0, 1, 0, 22]],
            AlertDescription::UnexpectedMessage,
        ),
        (
            &[],
            vec![&[24, 0, 0, 2, 0, 0, 22]],
            AlertDescription::DecodeError,
        ),
        (
            &[],
            vec![&[24, 0, 0, 1, 2, 22]],
            AlertDescription::IllegalParameter,
        ),
        (
            &[],
            vec![&[4, 0, 0, 0, 22]],
            AlertDescription::UnexpectedMessage,
        ),
        (
            &[],
            vec![&[4, 0, 255, 255, 22]],
            AlertDescription::UnexpectedMessage,
        ),
        (
            &[],
            vec![&[24, 0, 255, 255, 22]],
            AlertDescription::DecodeError,
        ),
    ] {
        let (mut host, mut row, conn) = crate::open(&bell, &line, &pair);
        let mut keys = Keys::new(conn);
        row.wire.input.land(raw);
        for part in parts {
            row.wire.input.land(&keys.record(part));
        }
        assert_eq!(row.step(&mut host), io::Step::Close);
        let mut reply = row.wire.output.send(65536);
        let (head, bytes) = reply.split_at_mut(5);
        assert_eq!(
            keys.rx
                .open_in_place(nonce(keys.iv), aead::Aad::from(head), bytes)
                .expect("alert"),
            [2, u8::from(alert), 21]
        );
        row.tls.end(&mut host, io::Cause::Done);
        assert_eq!(host.ends, [io::Cause::Layer]);
        assert_eq!(host.broken.len(), 1);
    }
}

#[test]
fn drips() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    row.plan.need = 10;
    row.plan.size = 10;
    for n in 1..=10 {
        conn.writer().write_all(b"x").expect("byte");
        row.wire.input.land(&peer::send(&mut conn));
        let said = row.run(&mut host).expect("drip");
        assert_eq!(
            (said.step() == io::Step::Rest, said.is_moved()),
            (n == 10, n == 10),
            "{n}"
        );
    }
}

struct Keys {
    rx: aead::LessSafeKey,
    iv: u128,
    tx: aead::LessSafeKey,
    base: u128,
    next: u64,
}

impl Keys {
    fn new(conn: rustls::Connection) -> Self {
        let secrets = conn.dangerous_extract_secrets().expect("keys");
        let (rx, iv) = key(secrets.rx);
        let (next, secret) = secrets.tx;
        let (tx, base) = key((0, secret));
        Self {
            rx,
            iv,
            tx,
            base,
            next,
        }
    }

    fn record(&mut self, inner: &[u8]) -> Vec<u8> {
        let [high, low] = (inner.len() as u16 + 16).to_be_bytes();
        let head = [23, 3, 3, high, low];
        let mut body = inner.to_vec();
        let nonce = nonce(self.base ^ u128::from(self.next));
        self.next += 1;
        self.tx
            .seal_in_place_append_tag(nonce, aead::Aad::from(head), &mut body)
            .expect("seal");
        [&head[..], &body].concat()
    }
}

#[test]
fn empties() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    for void in [&[23][..], &[1, 90, 21]] {
        let (mut host, mut row, conn) = crate::open(&bell, &line, &pair);
        let mut keys = Keys::new(conn);
        for n in 0..3 {
            for _ in 0..32 {
                row.wire.input.land(&keys.record(void));
            }
            row.wire.input.land(&keys.record(&[n, 23]));
            assert_eq!(row.step(&mut host), io::Step::Rest);
        }
        assert_eq!(row.plan.seen.data, [0, 1, 2]);
        for n in 0..=32 {
            row.wire.input.land(&keys.record(void));
            assert_eq!(row.step(&mut host) == io::Step::Rest, n < 32);
        }
        row.tls.end(&mut host, io::Cause::Done);
        assert_eq!(host.ends, [io::Cause::Layer]);
    }
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &pair);
    for n in 0..=32 {
        conn.refresh_traffic_keys().expect("update");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host) == io::Step::Rest, n < 32);
    }
}

#[test]
fn stuffed() {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let ticket = [4, 0, 0, 14, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 1, 7, 0, 0];
    for (count, fine) in [(32, true), (33, false)] {
        let mut host = pair.host(None);
        let mut row = crate::Dial::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let mut conn = pair.peer(true);
        row.shake(&mut host, &mut conn);
        conn.writer().write_all(b"x").expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), io::Step::Rest);
        let mut inner = ticket.repeat(count);
        inner.push(22);
        row.wire.input.land(&Keys::new(conn).record(&inner));
        assert_eq!(row.step(&mut host) == io::Step::Rest, fine, "{count}");
    }
}

fn drip<'d>(
    host: &mut crate::Host<'d>,
    row: &mut crate::Accept<'d>,
    conn: &mut rustls::Connection,
    moved: bool,
) -> io::Step {
    conn.writer().write_all(&[7; 100]).expect("record");
    let bytes = peer::send(conn);
    let (last, first) = bytes.split_last().expect("record");
    for part in first.chunks(10) {
        row.wire.input.land(part);
        let said = row.run(host).expect("turn");
        assert_eq!((said.step(), said.is_moved()), (io::Step::Read, moved));
        let said = row.run(host).expect("turn");
        assert_eq!((said.step(), said.is_moved()), (io::Step::Read, false));
    }
    row.wire.input.land(&[*last]);
    row.step(host)
}

#[test]
fn slow() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    let mut next = |size, need, moved| {
        (row.plan.size, row.plan.need) = (size, need);
        drip(&mut host, &mut row, &mut conn, moved)
    };
    assert_eq!(next(0, 0, false), io::Step::Rest);
    assert_eq!(next(0, 0, false), io::Step::Rest);
    assert_eq!(next(500, 0, false), io::Step::Read);
    assert_eq!(next(500, 0, true), io::Step::Read);
    assert_eq!(next(500, 0, true), io::Step::Rest);
    assert_eq!(next(0, 250, false), io::Step::Read);
    assert_eq!(next(0, 250, false), io::Step::Read);
    assert_eq!(next(0, 250, false), io::Step::Rest);
}

#[test]
fn units() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, conn) = crate::open(&bell, &line, &peer::Pair::aes());
    let mut keys = Keys::new(conn);
    row.plan.need = 2;
    row.wire.input.land(&keys.record(&[1, 23]));
    assert_eq!(row.step(&mut host), io::Step::Read);
    while bell.next().is_ok() {}
    for _ in 0..10 {
        row.wire.input.land(&keys.record(&[23]));
    }
    let spent = io::Step::Again(io::Why::Spent);
    for step in [spent, spent, io::Step::Read] {
        row.wire.units = 3;
        let said = row.run(&mut host).expect("turn");
        assert_eq!((said.step(), said.is_moved()), (step, false));
        assert!(bell.next().is_err());
    }
}

/// without output room, all pending records are still opened
#[test]
fn stalled() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    let full = row.wire.output.bytes.len() as u32;
    row.wire.output.end = full;
    for n in 0..8 {
        conn.writer().write_all(&[n]).expect("data");
    }
    row.wire.input.land(&peer::send(&mut conn));
    for (count, why) in [(4, io::Why::Spent), (8, io::Why::Room)] {
        row.wire.units = 3;
        assert_eq!(row.step(&mut host), io::Step::Again(why));
        assert_eq!(row.plan.seen.data.len(), count);
    }
    row.wire.output.end = 0;
    assert_eq!(row.step(&mut host), io::Step::Rest);
    let bytes = row.wire.output.send(65536);
    assert_eq!(peer::read(&mut conn, &bytes), [0, 1, 2, 3, 4, 5, 6, 7]);
}
