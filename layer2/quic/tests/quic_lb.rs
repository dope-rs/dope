use dope_quic::runtime::routing::{
    Shard,
    lb::{CID_LEN, Cipher, Config, Key},
};

#[test]
fn single_pass_vector() {
    let config = Config::try_from(6).expect("last config");
    let key = Key::new(
        config,
        0x00010203_04050607_08090a0b_0c0d0e0f_u128.to_be_bytes(),
    );
    let cipher = Cipher::try_new(&key).expect("prepare");
    let shard = Shard::from_index(0x11);
    let id = cipher.issue(
        shard,
        [0x22, 0x33, 0x44, 0x55, 0x66, 0x77, 0x88, 0x99],
        [0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff, 0xe5, 0x01],
    );
    assert_eq!(
        id.as_slice(),
        &[
            0xc5, 0x69, 0xc4, 0xe0, 0xd8, 0x6a, 0x7b, 0x04, 0x30, 0xd8, 0xcd, 0xb7, 0x80, 0x70,
            0xb4, 0xc5, 0x5a,
        ]
    );
    assert_eq!(cipher.shard(id.as_slice()), Some(shard));
    assert_eq!(cipher.shard(&id.as_slice()[..CID_LEN - 1]), None);
}

#[test]
fn retained_config() {
    let old = Config::try_from(0).expect("old config");
    let current = Config::try_from(5).expect("current config");
    let prior = Cipher::try_new(&Key::new(old, [1; 16])).expect("prior");
    let shard = Shard::from_index(255);
    let original = prior.issue(shard, [7; 8], [8; 8]);
    let mut key = Key::new(current, [2; 16]);
    key.retain(old, [1; 16]).expect("retained");
    assert_eq!(key.retain(old, [3; 16]), Err(old));
    assert_eq!(key.active(), current);
    assert!(key.configs().eq([(old, &[1; 16]), (current, &[2; 16])]));
    let rotated = Cipher::try_new(&key).expect("rotated");
    assert_eq!(rotated.shard(original.as_slice()), Some(shard));
    let next = rotated.issue(shard, [7; 8], [8; 8]);
    assert_eq!(next.as_slice()[0] >> 5, current.get());
    assert_ne!(&next.as_slice()[1..], &original.as_slice()[1..]);
    assert_eq!(prior.shard(next.as_slice()), None);
    assert_eq!(rotated.shard(next.as_slice()), Some(shard));
}

#[test]
fn refuses_wide_server_id() {
    assert_eq!(Config::try_from(7), Err(7));
    let config = Config::try_from(0).expect("config");
    let key = Key::new(
        config,
        0x2b7e1516_28aed2a6_abf71588_09cf4f3c_u128.to_be_bytes(),
    );
    let cipher = Cipher::try_new(&key).expect("prepare");
    let mut id = [0; CID_LEN];
    id[1..].copy_from_slice(&0x3ad77bb4_0d7a3660_a89ecaf3_2466ef97_u128.to_be_bytes());
    assert_eq!(cipher.shard(&id), None);
}
