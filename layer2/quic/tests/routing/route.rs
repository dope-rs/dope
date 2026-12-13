use dope_quic::runtime::routing::{
    Classic, Count, Direct, Encode, Group, LocalRoute, PeerRoute, Plain, Shard, Socket, Strategy,
};
use dope_quic::wire::packet::cid;
use o3::mem::raw::Storage;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

const BIND: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 0);
const ENTROPY: [u8; 8] = [0xc1, 1, 0x7f, 0x80, 0xff, 2, 0xfe, 3];

#[test]
fn cid_shape() {
    let count = Count::try_from(4).expect("four workers");
    let group: Group<Direct, Plain> = Group::bind(BIND, count, Direct).expect("hash group");
    let mut sockets = Storage::new(());
    let bindings = group.bindings(sockets.clear());
    assert_eq!(bindings.len(), usize::from(count.get()));
    for (index, binding) in bindings.enumerate() {
        let route = binding.route();
        let home = route.format();
        assert_eq!(usize::from(home.index()), index);
        let encoder = Plain.prepare(home, route.prefix()).expect("hash route");
        for entropy in [ENTROPY, [0; 8]] {
            let id = encoder.encode(entropy, [0x55; 8]);
            assert_eq!(id.as_slice(), &entropy);
            assert!(encoder.is_home(id.as_ref_id()));
        }
    }
}

#[test]
fn classic_pin_width() {
    let home = Shard::from_index(1);
    let route = Classic.prepare(home, None).expect("classic route");
    let id = route.encode(ENTROPY, [0; 8]);
    let mut bytes = [1; 10];
    bytes[1..9].copy_from_slice(&ENTROPY);
    assert_eq!(id.as_slice(), &bytes[..9]);
    for len in 8..=10 {
        let peer = cid::Id::try_from(&bytes[..len]).expect("peer CID");
        assert_eq!(home.matches(&peer), len == 9);
        assert_eq!(route.is_home(peer.as_ref_id()), len == 9);
    }
}

#[test]
fn rotated_bindings() {
    use dope_quic::runtime::routing::lb::{Cipher, Config, Key};
    use std::os::fd::AsRawFd;

    let count = Count::try_from(2).expect("two workers");
    let prior = Config::try_from(1).expect("prior config");
    let old = Key::new(prior, [0x11; 16]);
    let mut next = Key::new(Config::try_from(6).expect("new config"), [0x22; 16]);
    next.retain(prior, [0x11; 16]).expect("retain prior config");
    let mut retained = [cid::Id::default(); 2];
    for (relay, key) in [(false, old), (true, next)] {
        let group = if relay {
            Group::bind_relay(BIND, count, key.clone())
        } else {
            Group::bind_lb(BIND, count, key.clone())
        }
        .expect("bound group");
        let address = group.local_addr();
        assert_ne!(address.port(), 0);
        let decoder = Cipher::try_new(group.key()).expect("steering key");
        {
            let mut sockets = group.sockets();
            assert_eq!(sockets.len(), retained.len());
            assert_ne!(
                sockets.next().expect("first socket").as_raw_fd(),
                sockets.next().expect("second socket").as_raw_fd()
            );
        }
        let mut sockets = Storage::new(());
        let bindings = group.bindings(sockets.clear());
        assert_eq!(bindings.len(), retained.len());
        for (index, binding) in bindings.enumerate() {
            assert_eq!(binding.local_addr(), address);
            let route = binding.route();
            let home = route.format();
            assert_eq!(usize::from(home.index()), index);
            let prefix = route.prefix();
            assert_eq!(prefix.is_some(), relay);
            let encoder = key.prepare(home, prefix).expect("worker route");
            assert_eq!(encoder.home(), Some(home));
            let id = encoder.encode(ENTROPY, [0x55; 8]);
            assert_eq!(decoder.shard(id.as_slice()), Some(home));
            if relay {
                assert_ne!(id.as_slice(), retained[index].as_slice());
                assert_eq!(decoder.shard(retained[index].as_slice()), Some(home));
                for (worker, previous) in retained.iter().enumerate() {
                    assert_eq!(encoder.is_home(previous.as_ref_id()), worker == index);
                }
            } else {
                retained[index] = id;
            }
        }
    }
}

#[test]
fn projection_domain() {
    assert!(matches!(Count::try_from(0), Err(error) if error.actual() == 0));
    assert!(Count::try_from(1).expect("one shard is the minimum") == Count::MIN);
    assert!(matches!(Count::try_from(257), Err(error) if error.actual() == 257));
    let shard = Shard::from_index(255);
    assert!(<Shard as PeerRoute>::from_shard(shard) == Some(shard));
    assert!(<Plain as PeerRoute>::from_shard(Shard::from_index(0)) == Some(Plain));
    assert!(<Plain as PeerRoute>::from_shard(Shard::from_index(1)).is_none());

    let shards = Count::try_from(4).expect("four shards are inside the routing domain");
    for index in 0..12 {
        let (shard, path) = shards
            .resolve(3, index)
            .expect("the index is inside the declared dense topology");
        assert_eq!(usize::from(shard.index()) * 3 + path, index);
        assert!(path < 3);
    }
    assert!(shards.resolve(3, 12).is_none());
    assert!(shards.resolve(0, 0).is_none());
    assert!(shards.resolve(usize::MAX, 0).is_none());

    let shards = Count::try_from(256).expect("all byte-valued shards are inside the domain");
    assert!(shards.resolve(1, 255) == Some((Shard::from_index(255), 0)));
    assert!(shards.resolve(1, 256).is_none());
}
