use std::{
    array,
    hash::{BuildHasher, Hasher as _},
};

use dope_runtime::random::Entropy;
use dope_test::harness::Executor;
pub mod common;

use dope_core::driver::Seed;
use dope_runtime::random;

use crate::common::{
    random::{HASH_DOMAIN, HASH_INPUT, Purpose},
    scenario::rt::QUIC,
};

#[test]
fn preserves_hash_namespace() {
    let seed = Seed::acquire().expect("seed entropy");
    let name = random::HashSeed::from_seed(&seed, HASH_DOMAIN.instance(0));
    let same = random::HashSeed::from_seed(&seed, HASH_DOMAIN.instance(0));
    let exact = random::HashSeed::from_seed(&seed, HASH_DOMAIN.instance(1));
    let input = HASH_INPUT;
    let tuple = name.hash(&input);
    let raw = name.hash_bytes(input.0);
    let cloned = name.clone();
    assert_eq!(name.hash_one(input), tuple);
    assert_eq!(cloned.hash_one(input), tuple);
    for key in [&cloned, &same] {
        assert_eq!(key.hash(&input), tuple);
        assert_eq!(key.hash_bytes(input.0), raw);
    }
    assert_ne!(exact.hash(&input), tuple);
    assert_ne!(exact.hash_bytes(input.0), raw);

    let bytes: [u8; 32] = array::from_fn(|index| index as u8);
    let expected = name.hash_bytes(&bytes);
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
fn separates_roots() {
    const PATH: u64 = 0x7061_7468;
    Executor((), QUIC)
        .try_clean::<()>(|core, (), _| {
            let local = core.driver();
            let domain = HASH_DOMAIN.instance(0);
            let hash = random::HashState::new(local, domain);
            let seed = random::HashSeed::from_seed(local.driver_ref().random_seed(), domain);
            assert_eq!(hash.hash_one(HASH_INPUT), seed.hash_one(HASH_INPUT));
            let driver = random::Root::<Purpose>::try_acquire(local).expect("root identity");
            let root = random::Root::<Purpose>::try_acquire(local).expect("root identity");
            let word = root.word::<PATH>(17).into_bytes();
            assert_eq!(word, root.word::<PATH>(17).into_bytes());
            assert_ne!(word, driver.word::<PATH>(17).into_bytes());
            assert_ne!(
                driver.permute::<PATH>(17).into_bytes(),
                root.permute::<PATH>(17).into_bytes()
            );
            let hash = root.hash_seed::<PATH>().hash(&HASH_INPUT);
            assert_eq!(hash, root.hash_seed::<PATH>().hash(&HASH_INPUT));
            assert_ne!(hash, root.hash_seed::<{ PATH + 1 }>().hash(&HASH_INPUT));
            assert_ne!(hash, driver.hash_seed::<PATH>().hash(&HASH_INPUT));
        })
        .expect("random scope");
}
