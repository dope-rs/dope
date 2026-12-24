use rustls::{crypto::aws_lc_rs::cipher_suite, quic};

fn keys(suite: rustls::CipherSuite, ours: bool, side: rustls::Side) -> quic::Keys {
    use rustls::quic::Version;
    let provider = if ours {
        use dope_tls::Server;
        Server::provider()
    } else {
        use rustls::crypto::aws_lc_rs::default_provider;
        default_provider()
    };
    let suite = provider
        .cipher_suites
        .iter()
        .find_map(|one| one.tls13().filter(|_| one.suite() == suite))
        .expect("suite");
    let suite = suite.quic_suite().expect("QUIC");
    quic::Keys::initial(
        Version::V1,
        suite.suite,
        suite.quic,
        b"\x83\x94\xc8\xf0\x3e\x51\x57\x08",
        side,
    )
}

fn seal(keys: &quic::Keys, number: u64, packet: &mut Vec<u8>, body: usize) {
    let (head, text) = packet.split_at_mut(body);
    let tag = keys.local.packet.encrypt_in_place(number, head, text);
    packet.extend_from_slice(tag.expect("seal").as_ref());
    let (head, rest) = packet.split_at_mut(body);
    let (front, low) = head.split_last_chunk_mut::<4>().expect("number");
    let sealed = keys
        .local
        .header
        .encrypt_in_place(&rest[..16], &mut front[0], low);
    sealed.expect("mask");
}

fn open(keys: &quic::Keys, number: u64, packet: &mut [u8], body: usize) -> Option<Vec<u8>> {
    let (head, rest) = packet.split_at_mut(body);
    let (front, low) = head.split_last_chunk_mut::<4>().expect("number");
    let opened = keys
        .remote
        .header
        .decrypt_in_place(&rest[..16], &mut front[0], low);
    opened.expect("mask");
    let text = keys.remote.packet.decrypt_in_place(number, head, rest);
    text.ok().map(<[u8]>::to_vec)
}

#[test]
fn same() {
    use rustls::crypto::aws_lc_rs::cipher_suite::{
        TLS13_AES_256_GCM_SHA384, TLS13_CHACHA20_POLY1305_SHA256,
    };
    for suite in [
        cipher_suite::TLS13_AES_128_GCM_SHA256,
        TLS13_AES_256_GCM_SHA384,
        TLS13_CHACHA20_POLY1305_SHA256,
    ] {
        let suite = suite.suite();
        let [ours, theirs] = [true, false].map(|ours| keys(suite, ours, rustls::Side::Client));
        let [here, there] = [true, false].map(|ours| keys(suite, ours, rustls::Side::Server));
        for (first, body) in [(0x43, 13), (0xc3, 40), (0x43, 5), (0xe3, 30)] {
            for number in [0, 1, 255, 65_536, 1 << 40] {
                for size in [20, 21, 100, 1350] {
                    let mut plain: Vec<_> =
                        (0..body + size).map(|at| (at * 3 + size) as u8).collect();
                    plain[0] = first;
                    let [mut one, mut other] = [plain.clone(), plain.clone()];
                    seal(&ours, number, &mut one, body);
                    seal(&theirs, number, &mut other, body);
                    assert!(one == other, "{suite:?} {number} {size}");
                    let mut bad = one.clone();
                    bad[body + size / 2] ^= 1;
                    assert_eq!(open(&here, number, &mut bad, body), None);
                    for keys in [&here, &there] {
                        let mut packet = one.clone();
                        let text = open(keys, number, &mut packet, body);
                        assert_eq!(text.as_deref(), Some(&plain[body..]));
                        assert_eq!(packet[..body], plain[..body]);
                    }
                }
            }
        }
    }
}

#[test]
fn thread() {
    use std::thread::spawn;
    let suite = cipher_suite::TLS13_AES_128_GCM_SHA256.suite();
    let keys = keys(suite, true, rustls::Side::Client);
    let mut text = [0; 32];
    assert!(
        keys.local
            .packet
            .encrypt_in_place(1, b"head", &mut text)
            .is_ok()
    );

    let sealed = spawn(move || {
        let mut text = [0; 32];
        let sealed = keys
            .local
            .packet
            .encrypt_in_place(2, b"head", &mut text)
            .is_ok();
        (keys, sealed)
    });
    let (keys, sealed) = sealed.join().expect("thread");
    assert!(!sealed, "a context stays with its thread");
    assert!(
        keys.local
            .packet
            .encrypt_in_place(3, b"head", &mut text)
            .is_ok()
    );
}
