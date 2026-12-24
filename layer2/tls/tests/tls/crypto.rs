use dope_tls::crypto;
use o3::proof::range;
use std::num;

#[test]
fn salt() {
    let mut salt = [0; 256];
    for (out, byte) in salt.iter_mut().zip(0..=255) {
        *out = byte;
    }
    let root = crypto::Prk::try_extract(&salt, &[7; 32]).expect("long salt");
    let mut output = [0; 32];
    root.try_expand(&[0xa5; 80], &mut output)
        .expect("full context");
    assert_eq!(
        output,
        [
            0x86, 0x9e, 0xd0, 0xd6, 0x7c, 0x3e, 0x11, 0x0d, 0xb5, 0x41, 0xbb, 0x46, 0x4a, 0x47,
            0xb6, 0x05, 0x3c, 0x49, 0x19, 0x6f, 0x4f, 0xd6, 0xd7, 0xe5, 0x6c, 0x61, 0x11, 0x5b,
            0xa5, 0xbf, 0x70, 0x47,
        ]
    );
}

#[test]
fn digest() {
    use dope_tls::crypto::Sha1;
    assert_eq!(
        Sha1::try_new().expect("sha1").digest([b"a", b"bc"]),
        *b"\xa9\x99\x3e\x36\x47\x06\x81\x6a\xba\x3e\x25\x71\x78\x50\xc2\x6c\
          \x9c\xd0\xd8\x9d"
    );
    let expected = *b"\xba\x78\x16\xbf\x8f\x01\xcf\xea\x41\x41\x40\xde\x5d\xae\x22\x23\
          \xb0\x03\x61\xa3\x96\x17\x7a\x9c\xb4\x10\xff\x61\xf2\x00\x15\xad";
    let state = crypto::Sha256::try_new().expect("sha256");
    assert_eq!(state.digest(b"abc"), expected);
    let mut slot = crypto::Slot::EMPTY;
    state.start(&mut slot).update(b"discard");
    let mut digest = state.start(&mut slot);
    digest.update(b"a");
    digest.update(b"bc");
    assert_eq!(digest.finalize(), expected);
}

#[test]
fn rfc4231() {
    use o3::store::slot::Entry;
    let input = &[0x0b; 20];
    let hmac = crypto::Sha256::hmac();
    let mut keys = None;
    let Entry::Vacant(place) = Entry::at(&mut keys) else {
        panic!("fresh key slot");
    };
    let [other, key] = hmac.install(place, [b"", input]).expect("keys");
    let mut first = zeroize::Zeroizing::new([0; 32]);
    let mut tag = zeroize::Zeroizing::new([0; 32]);
    hmac.try_sign(input, [(b"Hi There!", &mut first), (b"Hi There", &mut tag)])
        .expect("sign");
    assert_eq!(
        *tag,
        *b"\xb0\x34\x4c\x61\xd8\xdb\x38\x53\x5c\xa8\xaf\xce\xaf\x0b\xf1\x2b\
          \x88\x1d\xc2\x00\xc9\x83\x3d\xa7\x26\xe9\x37\x6c\x2e\x32\xcf\xf7"
    );
    let body = key
        .try_body(b"Hi There!".as_slice(), &first)
        .expect("matching tag");
    assert!(key.try_body(body, &tag).is_err(), "other body");
    assert!(
        other.try_body(b"Hi There".as_slice(), &tag).is_err(),
        "other key"
    );
    let mut slot = crypto::Slot::EMPTY;
    other.start(&mut slot).update(b"discard");
    let mut mac = key.start(&mut slot);
    mac.update(b"Hi");
    mac.update(b" There");
    assert_eq!(*mac.prefix::<16>(), tag[..16]);
}

#[test]
fn rfc7677() {
    let mut slot = crypto::Slot::EMPTY;
    let key = crypto::Sha256::hmac().try_key(b"pencil").expect("key");
    let mut salt = key.start(&mut slot);
    salt.update(b"\x5b\x6d\x99\x68\x9d\x12\x35\x8e\xec\xa0\x4b\x14\x12\x36\xfa\x81");
    let mut first = zeroize::Zeroizing::new([0; 32]);
    salt.first(&mut first);
    let mut job = crypto::Rounds::new(
        &first,
        range::Fitted::<num::NonZeroU32, range::Between<4096, 100_000>>::fixed::<4096>(),
    );
    let budget = num::NonZero::new(256).expect("budget");
    for _ in 0..15 {
        assert!(job.advance(&key, budget).is_none());
    }
    assert_eq!(
        job.advance(&key, budget),
        Some(
            b"\xc4\xa4\x95\x10\x32\x3a\xb4\xf9\x52\xca\xc1\xfa\x99\x44\x19\x39\
          \xe7\x8e\xa7\x4d\x6b\xe8\x1d\xdf\x70\x96\xe8\x75\x13\xdc\x61\x5d"
        )
    );
}

#[test]
fn rfc7914() {
    type Count = range::Fitted<num::NonZeroU32, range::Between<1, 100_000>>;
    for (secret, salt, count, want) in [
        (
            &b"passwd"[..],
            &b"salt"[..],
            Count::fixed::<1>(),
            b"\x55\xac\x04\x6e\x56\xe3\x08\x9f\xec\x16\x91\xc2\x25\x44\xb6\x05\
              \xf9\x41\x85\x21\x6d\xde\x04\x65\xe6\x8b\x9d\x57\xc2\x0d\xac\xbc",
        ),
        (
            b"Password",
            b"NaCl",
            Count::fixed::<80_000>(),
            b"\x4d\xdc\xd8\xf6\x0b\x98\xbe\x21\x83\x0c\xee\x5e\xf2\x27\x01\xf9\
              \x64\x1a\x44\x18\xd0\x4c\x04\x14\xae\xff\x08\x87\x6b\x34\xab\x56",
        ),
    ] {
        let mut slot = crypto::Slot::EMPTY;
        let key = crypto::Sha256::hmac().try_key(secret).expect("key");
        let mut mac = key.start(&mut slot);
        mac.update(salt);
        let mut first = zeroize::Zeroizing::new([0; 32]);
        mac.first(&mut first);
        let mut job = crypto::Rounds::new(&first, count);
        assert_eq!(job.advance(&key, num::NonZero::<u32>::MAX), Some(want));
    }
}

#[test]
fn rfc5869() {
    let root = crypto::Prk::try_extract(
        b"\x00\x01\x02\x03\x04\x05\x06\x07\x08\x09\x0a\x0b\x0c",
        &[0x0b; 22],
    )
    .expect("extract");
    let mut output = [0; 42];
    root.try_expand(b"\xf0\xf1\xf2\xf3\xf4\xf5\xf6\xf7\xf8\xf9", &mut output)
        .expect("expand");
    assert_eq!(
        output,
        *b"\x3c\xb2\x5f\x25\xfa\xac\xd5\x7a\x90\x43\x4f\x64\xd0\x36\x2f\x2a\
          \x2d\x2d\x0a\x90\xcf\x1a\x5a\x4c\x5d\xb0\x2d\x56\xec\xc4\xc5\xbf\
          \x34\x00\x72\x08\xd5\xb8\x87\x18\x58\x65"
    );
}
