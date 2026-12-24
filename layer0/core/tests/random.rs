use dope::random;
use std::hash::{BuildHasher as _, Hasher as _};

const INPUT: (&[u8], &[u8]) = (b"name", b"value");
const DOMAIN: [u8; 8] = *b"testhash";

#[test]
fn domain() {
    use dope::random::Salt;
    let seed = random::Seed::new().expect("seed entropy");
    let name = Salt::from_seed(&seed, random::Domain::new(DOMAIN, 0));
    let same = Salt::from_seed(&seed, random::Domain::new(DOMAIN, 0));
    let exact = Salt::from_seed(&seed, random::Domain::new(DOMAIN, 1));
    let input = INPUT;
    let tuple = name.hash(&input);
    let raw = name.bytes(input.0);
    let cloned = name.clone();
    assert_eq!(name.hash_one(input), tuple);
    assert_eq!(cloned.hash_one(input), tuple);
    for key in [&cloned, &same] {
        assert_eq!(key.hash(&input), tuple);
        assert_eq!(key.bytes(input.0), raw);
    }
    assert_ne!(exact.hash(&input), tuple);
    assert_ne!(exact.bytes(input.0), raw);

    let mut bytes = [0; 32];
    for (byte, value) in bytes.iter_mut().zip(0u8..) {
        *byte = value;
    }
    let expected = name.bytes(&bytes);
    for prefix in 0..8 {
        let mut hash = name.build_hasher();
        let (head, body) = bytes.split_at(prefix);
        hash.write(head);
        hash.write(&[]);
        hash.write(&body[..1]);
        hash.write_u8(body[1]);
        hash.write_u16(u16::from_ne_bytes(*body[2..].first_chunk().expect("u16")));
        hash.write_u32(u32::from_ne_bytes(*body[4..].first_chunk().expect("u32")));
        hash.write_u64(u64::from_ne_bytes(*body[8..].first_chunk().expect("u64")));
        let (word, tail) = body[16..].split_first_chunk().expect("word");
        hash.write_usize(usize::from_ne_bytes(*word));
        hash.write(tail);
        hash.write(&[]);
        assert_eq!(hash.finish(), expected, "prefix {prefix}");
    }
}

#[test]
fn words() {
    use dope::random::Root;
    let seed = random::Seed::new().expect("seed entropy");
    let root = |at| Root::from_seed(&seed, random::Domain::new(DOMAIN, at));
    let (one, two) = (root(1), root(2));
    assert_eq!(one.word(17), root(1).word(17));
    assert_ne!(one.word(17), one.word(18));
    assert_ne!(one.word(17), two.word(17));
}
