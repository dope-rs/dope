mod border;
mod own;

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

/// the answer to a KeyUpdate goes out in front of our next record, one for all; input goes on until then
#[test]
fn owed() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &peer::Pair::aes());
    row.plan.size = 3;
    for (n, step) in [
        (1, io::Step::Read),
        (2, io::Step::Read),
        (3, io::Step::Rest),
    ] {
        assert_eq!(row.wire.output.end, 0, "nothing by itself");
        conn.refresh_traffic_keys().expect("update");
        conn.writer().write_all(&[n]).expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), step);
    }
    let bytes = row.wire.output.send(65536);
    assert_eq!(peer::sizes(&bytes), [22, 20]);
    assert_eq!(peer::read(&mut conn, &bytes), [1, 2, 3]);
}

/// its key lasts for sixteen records of text, or for the last one a KeyUpdate
pub(super) fn short(suite: rustls::SupportedCipherSuite) -> rustls::SupportedCipherSuite {
    use rustls::{CipherSuiteCommon, Tls12CipherSuite};
    match suite {
        rustls::SupportedCipherSuite::Tls13(s) => {
            use rustls::Tls13CipherSuite;
            rustls::SupportedCipherSuite::Tls13(Box::leak(Box::new(Tls13CipherSuite {
                common: CipherSuiteCommon {
                    confidentiality_limit: 17,
                    ..s.common
                },
                ..*s
            })))
        }
        rustls::SupportedCipherSuite::Tls12(s) => {
            rustls::SupportedCipherSuite::Tls12(Box::leak(Box::new(Tls12CipherSuite {
                common: CipherSuiteCommon {
                    confidentiality_limit: 17,
                    ..s.common
                },
                ..*s
            })))
        }
    }
}

/// the KeyUpdate takes the last number of the key and goes in front of the text
#[test]
fn spent() {
    use rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let limited = peer::Pair::new(short(TLS13_AES_128_GCM_SHA256), None);
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &limited);
    let mut renewed = Vec::new();
    for n in 0..40 {
        conn.writer().write_all(&[n]).expect("write");
        row.wire.input.land(&peer::send(&mut conn));
        row.step(&mut host);
        let bytes = row.wire.output.send(65536);
        if peer::sizes(&bytes).len() == 2 {
            renewed.push(n);
        }
        assert_eq!(peer::read(&mut conn, &bytes), [n]);
    }
    assert_eq!(renewed, [16, 32]);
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

/// what rustls tells a peer that breaks the rules, and when it ends without a word
#[test]
fn refuses() {
    use rustls::AlertDescription;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let long = [vec![7; 16_385], vec![23]].concat();
    for (raw, parts, alert) in [
        (
            &[20, 3, 3, 0, 1, 1][..],
            vec![],
            Some(AlertDescription::UnexpectedMessage),
        ),
        (
            &[
                23, 3, 3, 0, 16, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
            ],
            vec![],
            Some(AlertDescription::BadRecordMac),
        ),
        (
            &[24, 3, 3, 0, 1, 1],
            vec![],
            Some(AlertDescription::BadRecordMac),
        ),
        (
            &[23, 4, 3, 0, 1, 1],
            vec![],
            Some(AlertDescription::DecodeError),
        ),
        (
            &[22, 3, 3, 0, 0],
            vec![],
            Some(AlertDescription::DecodeError),
        ),
        (&[], vec![&long[..]], Some(AlertDescription::RecordOverflow)),
        (&[], vec![&[21]], Some(AlertDescription::DecodeError)),
        (
            &[],
            vec![&[24, 0, 0, 1, 0, 24, 0, 0, 1, 0, 22]],
            Some(AlertDescription::UnexpectedMessage),
        ),
        (
            &[],
            vec![&[24, 0, 0, 2, 0, 0, 22]],
            Some(AlertDescription::DecodeError),
        ),
        (
            &[],
            vec![&[24, 0, 0, 1, 2, 22]],
            Some(AlertDescription::IllegalParameter),
        ),
        (
            &[],
            vec![&[4, 0, 0, 0, 22]],
            Some(AlertDescription::DecodeError),
        ),
        (&[], vec![&[0, 0]], None),
        (&[], vec![&[24, 0, 22], &[1, 0, 21]], None),
        (&[], vec![&[24, 1, 0, 0, 22]], None),
    ] {
        let (mut host, mut row, conn) = crate::open(&bell, &line, &pair);
        let mut keys = Keys::new(conn);
        row.wire.input.land(raw);
        for part in parts {
            row.wire.input.land(&keys.record(part));
        }
        let step = row.run(&mut host).ok().map(|said| said.pause.step);
        assert_eq!(step, alert.map(|_| io::Step::Close));
        let bytes = row.wire.output.send(65536);
        let told = alert.map(|alert| vec![2, u8::from(alert), 21]);
        assert_eq!(keys.read(&bytes), told.unwrap_or_default());
        row.tls.end(&mut host, io::Cause::Done);
        assert_eq!(host.ends, [io::Cause::Layer]);
        assert_eq!(host.broken.len(), 1);
    }
}

/// a KeyUpdate cut in two records: rustls keeps the first part, and we write meanwhile
#[test]
fn halves() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    for cut in 1..5 {
        let (mut host, mut row, conn) = crate::open(&bell, &line, &pair);
        let mut keys = Keys::new(conn);
        let (front, back) = [24, 0, 0, 1, 0].split_at(cut);
        for (n, part) in [front, back].into_iter().enumerate() {
            row.wire.input.land(&keys.record(&[part, &[22]].concat()));
            assert_eq!(row.step(&mut host), io::Step::Rest);
            row.plan.seen.data.push(n as u8);
            assert_eq!(row.step(&mut host), io::Step::Rest);
            let bytes = row.wire.output.send(65536);
            assert_eq!(keys.read(&bytes), [n as u8, 23], "{cut}");
        }
        assert!(row.wire.input.left().is_empty());
    }
}

/// a message of the handshake that never comes whole is kept up to 64 KiB
#[test]
fn hoards() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let (mut host, mut row, conn) = crate::open(&bell, &line, &peer::Pair::aes());
    let mut keys = Keys::new(conn);
    row.wire.input.land(&keys.record(&[24, 0, 255, 255, 22]));
    let mut count = 0;
    while row.run(&mut host).is_ok() {
        count += 1;
        assert!(count < 3000, "nobody ends it");
        row.wire.input.land(&keys.record(&[7, 22]));
    }
    assert_eq!(count, 0x1_0000 / 23 + 1);
}

/// a server of TLS 1.2 that asks our client to begin anew is refused with a warning, the second time ends it
#[test]
fn anew() {
    use rustls::crypto::aws_lc_rs::cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256;
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::new(TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, None);
    for (records, is_fine) in [
        (&[&[0; 4][..]][..], true),
        (&[&[0; 4], &[0; 4]], false),
        (&[&[0; 8]], false),
    ] {
        let mut host = pair.host(None);
        let mut row = crate::Dial::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let mut conn = pair.peer(true);
        row.shake(&mut host, &mut conn);
        let secrets = conn.dangerous_extract_secrets().expect("keys");
        let (mut next, (key, base)) = (secrets.tx.0, key((0, secrets.tx.1)));
        for hello in records {
            let mut body = hello.to_vec();
            let nonces = (base ^ u128::from(next)).to_be_bytes();
            let head = [22, 3, 3, 0, body.len() as u8];
            let label = [&next.to_be_bytes()[..], &head].concat();
            key.seal_in_place_append_tag(
                nonce(base ^ u128::from(next)),
                aead::Aad::from(label),
                &mut body,
            )
            .expect("seal");
            next += 1;
            let size = (8 + body.len()) as u8;
            row.wire.input.land(&[22, 3, 3, 0, size]);
            row.wire.input.land(&nonces[8..]);
            row.wire.input.land(&body);
        }
        let step = row.step(&mut host);
        let bytes = row.wire.output.send(65536);
        assert_eq!(peer::sizes(&bytes), [26], "one warning");
        if is_fine {
            assert_eq!(step, io::Step::Rest);
            continue;
        }
        assert_eq!(step, io::Step::Room, "until it is out");
        assert!(row.run(&mut host).is_err());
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
            (said.pause.step == io::Step::Rest, said.moved),
            (n == 10, n == 10),
            "{n}"
        );
    }
}

struct Keys {
    rx: aead::LessSafeKey,
    iv: u128,
    seen: u64,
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
            seen: 0,
            tx,
            base,
            next,
        }
    }

    /// opens our next record, if there is one
    fn read(&mut self, bytes: &[u8]) -> Vec<u8> {
        let Some((head, body)) = bytes.split_at_checked(5) else {
            return Vec::new();
        };
        let mut body = body.to_vec();
        let nonce = nonce(self.iv ^ u128::from(self.seen));
        self.seen += 1;
        let text = self
            .rx
            .open_in_place(nonce, aead::Aad::from(head), &mut body);
        text.expect("open").to_vec()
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

/// rustls bears 32 records without text in a row, four warnings in all, and 32 KeyUpdates between two texts
#[test]
fn empties() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let (mut host, mut row, conn) = crate::open(&bell, &line, &pair);
    let mut keys = Keys::new(conn);
    for n in 0..3 {
        for _ in 0..32 {
            row.wire.input.land(&keys.record(&[23]));
        }
        row.wire.input.land(&keys.record(&[n, 23]));
        assert_eq!(row.step(&mut host), io::Step::Rest);
    }
    assert_eq!(row.plan.seen.data, [0, 1, 2]);
    for (void, most) in [(&[23][..], 32), (&[1, 90, 21], 4)] {
        let (mut host, mut row, conn) = crate::open(&bell, &line, &pair);
        let mut keys = Keys::new(conn);
        for n in 0..=most {
            row.wire.input.land(&keys.record(void));
            assert_eq!(row.run(&mut host).is_ok(), n < most, "{n}");
        }
        row.tls.end(&mut host, io::Cause::Done);
        assert_eq!(host.ends, [io::Cause::Layer]);
    }
    let (mut host, mut row, mut conn) = crate::open(&bell, &line, &pair);
    for n in 0..=32 {
        conn.refresh_traffic_keys().expect("update");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.run(&mut host).is_ok(), n < 32);
    }
}

/// many tickets in one record
#[test]
fn stuffed() {
    let bell = wake::Bell::new().expect("bell");
    let pair = peer::Pair::aes();
    let ticket = [4, 0, 0, 14, 0, 0, 0, 9, 0, 0, 0, 0, 0, 0, 1, 7, 0, 0];
    let mut host = pair.host(None);
    let mut row = crate::Dial::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    let mut conn = pair.peer(true);
    row.shake(&mut host, &mut conn);
    conn.writer().write_all(b"x").expect("data");
    row.wire.input.land(&peer::send(&mut conn));
    assert_eq!(row.step(&mut host), io::Step::Rest);
    let mut inner = ticket.repeat(900);
    inner.push(22);
    let mut keys = Keys::new(conn);
    row.wire.input.land(&keys.record(&inner));
    row.wire.input.land(&keys.record(b"y\x17"));
    assert_eq!(row.step(&mut host), io::Step::Rest);
    assert_eq!(row.plan.seen.data, b"xy");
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
        assert_eq!((said.pause.step, said.moved), (io::Step::Read, moved));
        let said = row.run(host).expect("turn");
        assert_eq!((said.pause.step, said.moved), (io::Step::Read, false));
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
    for step in [io::Step::Spent, io::Step::Spent, io::Step::Read] {
        row.wire.units = 3;
        let said = row.run(&mut host).expect("turn");
        assert_eq!((said.pause.step, said.moved), (step, false));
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
    for (count, step) in [(4, io::Step::Spent), (8, io::Step::Room)] {
        row.wire.units = 3;
        assert_eq!(row.step(&mut host), step);
        assert_eq!(row.plan.seen.data.len(), count);
    }
    row.wire.output.end = 0;
    assert_eq!(row.step(&mut host), io::Step::Rest);
    let bytes = row.wire.output.send(65536);
    assert_eq!(peer::read(&mut conn, &bytes), [0, 1, 2, 3, 4, 5, 6, 7]);
}
