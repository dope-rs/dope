use crate::peer;
use dope::wake;
use dope_manifold::io;
use std::sync;

#[test]
fn early() {
    use rustls::client::Resumption;
    use std::io::Write;
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    for (count, size) in [
        (1, 500),
        (8, 500),
        (11, 1400),
        (1, 9000),
        (1, 16000),
        (200, 1),
    ] {
        use crate::shake;
        use rustls::Connection;
        let mut pair = peer::Pair::aes();
        pair.client.resumption = Resumption::in_memory_sessions(8);
        pair.client.enable_early_data = true;
        let ours = pair.server.clone();
        pair.server.max_early_data_size = 16384;
        shake(
            pair.server.clone().into(),
            pair.client.clone().into(),
            "localhost",
        )
        .expect("ticket");
        pair.server = ours;
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let Connection::Client(mut conn) = pair.peer(false) else {
            panic!("client")
        };
        let mut data = conn.early_data().expect("a ticket for early data");
        for _ in 0..count {
            assert_eq!(data.write(&vec![7; size]).expect("early"), size);
        }
        let mut conn = Connection::from(conn);
        row.shake(&mut host, &mut conn);
        conn.writer().write_all(b"late").expect("data");
        row.wire.input.land(&peer::send(&mut conn));
        assert_eq!(row.step(&mut host), io::Step::Rest, "{count} of {size}");
        assert_eq!(row.plan.seen.data, b"late");
    }
}

#[test]
fn bounds() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    for (first, next, most) in [
        (
            &[22, 3, 1, 0, 4, 1, 0, 255, 255][..],
            &[22, 3, 1, 0, 0][..],
            0,
        ),
        (
            &[22, 3, 1, 0, 4, 1, 0, 255, 255],
            &[22, 3, 1, 0, 1, 7],
            11_000,
        ),
        (&[22, 3, 1, 0, 4, 1, 1, 0, 0], &[22, 3, 1, 0, 1, 7], 0),
        (&[22, 3, 1, 0, 1, 1], &[22, 3, 1, 0, 1, 0], 11_000),
    ] {
        use dope_tls::Error;
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let mut count = 0;
        row.wire.input.land(first);
        let error = loop {
            match row.run(&mut host) {
                Ok(said) if said.pause.step == io::Step::Wait => {}
                Ok(_) => {
                    count += 1;
                    assert!(count <= most + 2, "{count}");
                    row.wire.input.land(next);
                }
                Err(error) => break error,
            }
        };
        assert!(matches!(error, Error::Tls(_)));
    }
}

#[test]
fn units() {
    let bell = wake::Bell::new().expect("bell");
    let line = dope_tls::Line::new();
    let pair = peer::Pair::aes();
    let mut host = pair.host(Some(&line));
    let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
    let hello = peer::send(&mut pair.peer(false));
    for part in hello[5..].chunks(10) {
        row.wire.input.land(&[22, 3, 1, 0, part.len() as u8]);
        row.wire.input.land(part);
    }
    row.wire.units = 9;
    let left = peer::sizes(row.wire.input.left()).len();
    assert_eq!(row.step(&mut host), io::Step::Spent);
    assert_eq!(peer::sizes(row.wire.input.left()).len(), left - 10);
}

/// the master secret of a client of TLS 1.2
#[derive(Debug, Default)]
struct Log(sync::Mutex<Vec<u8>>);

impl rustls::KeyLog for Log {
    fn log(&self, _: &str, _: &[u8], secret: &[u8]) {
        *self.0.lock().expect("one thread") = secret.to_vec();
    }
}

/// the expansion of TLS 1.2 with SHA-256 (RFC 5246, 5)
fn expand(secret: &[u8], seed: &[u8], count: usize) -> Vec<u8> {
    use aws_lc_rs::hmac::{HMAC_SHA256, Key, sign};
    let key = Key::new(HMAC_SHA256, secret);
    let (mut last, mut bytes) = (sign(&key, seed), Vec::new());
    while bytes.len() < count {
        bytes.extend_from_slice(sign(&key, &[last.as_ref(), seed].concat()).as_ref());
        last = sign(&key, last.as_ref());
    }
    bytes
}

/// half a message behind the Finished of a client, in one record: rustls refuses it before a layer sees it
#[test]
fn trailing() {
    let bell = wake::Bell::new().expect("bell");
    for more in [&[][..], &[1, 0, 0, 100, 3, 3, 7]] {
        use crate::peer::read;
        use aws_lc_rs::aead::{self, AES_128_GCM, LessSafeKey, Nonce};
        use rustls::crypto::aws_lc_rs::cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256;
        use std::sync::Arc;
        let line = dope_tls::Line::new();
        let log = Arc::new(Log::default());
        let mut pair = peer::Pair::new(TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256, None);
        pair.client.key_log = log.clone();
        let mut host = pair.host(Some(&line));
        let mut row = crate::Accept::new(&mut host, bell.wake(0), 65536, crate::Plan::new(0));
        let mut conn = pair.peer(false);
        let hello = peer::send(&mut conn);
        row.wire.input.land(&hello);
        row.step(&mut host);
        let flight = row.wire.output.send(65536);
        read(&mut conn, &flight);
        let bytes = peer::send(&mut conn);
        let sizes = peer::sizes(&bytes);
        let at = bytes.len() - 5 - sizes.last().expect("finished");
        let secret = log.0.lock().expect("one thread").clone();
        let seed = [b"key expansion", &flight[11..43], &hello[11..43]].concat();
        let keys = expand(&secret, &seed, 40);
        let key = aead::UnboundKey::new(&AES_128_GCM, &keys[..16]).expect("key");
        let key = LessSafeKey::new(key);
        let (first, last) = bytes.split_at(at);
        let nonce = [&keys[32..36], &last[5..13]].concat();
        let nonce = || Nonce::try_assume_unique_for_key(&nonce).expect("nonce");
        let label = |size: usize| {
            let head = [22, 3, 3, 0, size as u8];
            aead::Aad::from([&[0; 8][..], &head].concat())
        };
        let mut body = last[13..].to_vec();
        let text = key.open_in_place(nonce(), label(16), &mut body);
        let mut body = [text.expect("finished"), more].concat();
        let size = body.len();
        key.seal_in_place_append_tag(nonce(), label(size), &mut body)
            .expect("seal");
        row.wire.input.land(first);
        row.wire.input.land(&[22, 3, 3, 0, (8 + body.len()) as u8]);
        row.wire.input.land(&last[5..13]);
        row.wire.input.land(&body);
        let step = if more.is_empty() {
            io::Step::Rest
        } else {
            io::Step::Close
        };
        assert_eq!(row.step(&mut host), step);
        assert_eq!(row.plan.seen.ready, more.is_empty());
    }
}
