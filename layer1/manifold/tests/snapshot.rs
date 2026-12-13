use std::net::SocketAddr;

use dope_manifold::service::{self, Endpoint, Revision, Snapshot};
use dope_test::alloc::Tracker;
use o3::depot::array;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn accepts_endpoint_limit() {
    let mut peers = array::Vec::<_, { service::MAX_ENDPOINTS }>::new();
    let mut fill = peers.fill(array::Len::MAX);
    while let Some((slot, out)) = fill.row() {
        let index = slot.index();
        out.insert(Endpoint::new(index, index));
    }
    let snap = Snapshot::from_vec(Revision::new(1), peers);

    assert_eq!(snap.endpoints().len(), service::MAX_ENDPOINTS);
}

#[test]
fn snapshot_no_alloc() {
    let first = SocketAddr::from(([127, 0, 0, 1], 10_016));
    let second = SocketAddr::from(([127, 0, 0, 1], 10_017));

    let revision = Revision::new(1);
    let single =
        Tracker::no_alloc(|| Snapshot::<_>::from_one(revision, Endpoint::new(first, first)));
    assert_eq!(single.endpoints().len(), 1);
    let pair = Tracker::no_alloc(|| {
        let peers = [first, second].map(|addr| Endpoint::new(addr, addr));
        Snapshot::from_vec(revision, array::Vec::from(peers))
    });
    assert_eq!(pair.endpoints().len(), 2);
}
