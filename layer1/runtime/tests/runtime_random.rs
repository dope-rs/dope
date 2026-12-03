use dope_core::executor::Build as _;
use std::{
    array,
    hash::{BuildHasher, Hasher as _},
    mem,
};

use dope_runtime::random::Entropy;
use dope_test::reclaim::Events;
pub mod common;

use dope_core::{driver::Seed, driver::settings};
use dope_runtime::random;

use crate::common::{
    random::{HASH_DOMAIN, HASH_INPUT, Purpose},
    scenario::rt::Configured,
};

#[test]
fn preserves_hash_namespace() {
    let seed = Seed::acquire().expect("seed entropy");
    let name = random::HashSeed::from_seed(&seed, HASH_DOMAIN.instance(0));
    let same = random::HashSeed::from_seed(&seed, HASH_DOMAIN.instance(0));
    let exact = random::HashSeed::from_seed(&seed, HASH_DOMAIN.instance(1));
    let input = HASH_INPUT;
    assert_eq!(name.hash_one(input), name.hash(&input));
    assert_eq!(name.hash_one(input), name.clone().hash_one(input));
    assert_eq!(name.hash(&input), name.clone().hash(&input));
    assert_eq!(name.hash(&input), same.hash(&input));
    assert_ne!(name.hash(&input), exact.hash(&input));
    assert_eq!(name.hash_bytes(input.0), name.clone().hash_bytes(input.0));
    assert_eq!(name.hash_bytes(input.0), same.hash_bytes(input.0));
    assert_ne!(name.hash_bytes(input.0), exact.hash_bytes(input.0));

    let bytes: [u8; 32] = array::from_fn(|index| index as u8);
    let expected = name.hash_bytes(&bytes);
    let width = mem::size_of::<usize>();
    for prefix in 0..8 {
        let mut hash = name.build_hasher();
        hash.write(&bytes[..prefix]);
        hash.write(&[]);
        hash.write(&bytes[prefix..prefix + 1]);
        hash.write_u8(bytes[prefix + 1]);
        hash.write_u16(u16::from_ne_bytes(
            bytes[prefix + 2..prefix + 4].try_into().expect("two bytes"),
        ));
        hash.write_u32(u32::from_ne_bytes(
            bytes[prefix + 4..prefix + 8]
                .try_into()
                .expect("four bytes"),
        ));
        hash.write_u64(u64::from_ne_bytes(
            bytes[prefix + 8..prefix + 16]
                .try_into()
                .expect("eight bytes"),
        ));
        hash.write_usize(usize::from_ne_bytes(
            bytes[prefix + 16..prefix + 16 + width]
                .try_into()
                .expect("word bytes"),
        ));
        hash.write(&bytes[prefix + 16 + width..]);
        hash.write(&[]);
        assert_eq!(hash.finish(), expected, "prefix {prefix}");
    }
}

#[test]
fn separates_roots() {
    let mut reports = Events::default();
    ().run(
        Configured::quic::<2, 8>()
            .config()
            .with_domains(settings::Domain::ONE),
        (),
        (),
        &mut reports,
        |(), _, core| {
            let local = core.driver();
            let domain = HASH_DOMAIN.instance(0);
            let hash = random::HashState::new(&local, domain);
            let seed = random::HashSeed::from_seed(local.driver_ref().random_seed(), domain);
            assert_eq!(hash.hash_one(HASH_INPUT), seed.hash_one(HASH_INPUT));
            let driver = random::Root::<Purpose>::try_acquire(&local).expect("root identity");
            let root = random::Root::<Purpose>::try_acquire(&local).expect("root identity");
            assert_eq!(
                root.word::<0x7061_7468>(17).into_bytes(),
                root.word::<0x7061_7468>(17).into_bytes()
            );
            assert_ne!(
                driver.word::<0x7061_7468>(17).into_bytes(),
                root.word::<0x7061_7468>(17).into_bytes()
            );
            assert_ne!(
                driver.permute::<0x7061_7468>(17).into_bytes(),
                root.permute::<0x7061_7468>(17).into_bytes()
            );
            let hash = root.hash_seed::<0x7061_7468>().hash(&HASH_INPUT);
            assert_eq!(hash, root.hash_seed::<0x7061_7468>().hash(&HASH_INPUT));
            assert_ne!(hash, root.hash_seed::<0x7061_7469>().hash(&HASH_INPUT));
            assert_ne!(hash, driver.hash_seed::<0x7061_7468>().hash(&HASH_INPUT));
        },
        |result| result.expect("random scope"),
    );
    assert!(
        reports.0.is_empty(),
        "unexpected reclaimed operations: {:?}",
        reports.0
    );
}
