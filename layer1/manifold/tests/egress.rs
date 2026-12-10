use dope_manifold::network::conn::egress;
use dope_net::link::egress::{ResidentSize, data::raw::Payload as _};
use dope_test::alloc::Tracker;
use o3::buffer::{
    self,
    resident::{self, bound},
    storage,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn charges_shared() {
    let bytes = b"borrowed-egress".to_vec();
    let borrowed = storage::Shared::<resident::State<'_>>::from(bytes.as_slice());
    assert!(borrowed.extent::<true>().resident() == ResidentSize::ZERO);

    let shared = (storage::Shared::try_copy(b"shared-egress"))
        .expect("the shared egress fixture must fit storage");
    let expected = buffer::Residency::resident(&shared);
    let shared = storage::Shared::<resident::State<'_>>::from(shared);
    assert_eq!(shared.extent::<true>().resident().get(), expected);

    let bytes = b"HTTP/1.1 100 Continue\r\n\r\n";
    let fixed = Tracker::no_alloc(|| egress::NonEmpty::<_>::from_array(bytes));
    assert_eq!(fixed.as_inner().as_ref().as_ptr(), bytes.as_ptr());
    assert_eq!(fixed.geometry().wire().widen().get(), bytes.len());
    assert!(fixed.charge().resident() == ResidentSize::ZERO);
}

#[test]
fn nonempty_rejection() {
    let shared =
        storage::Shared::try_copy(b"bound-owner").expect("the response fixture must fit storage");
    let pointer = shared.as_ref().as_ptr();
    let charge = shared.extent::<true>();
    let result = Tracker::no_alloc(|| egress::NonEmpty::<_, bound::AtMost<0>>::try_bound(shared));
    let (shared, cause) = result.err().expect("bound rejection").into_parts();
    assert!(
        matches!(cause, egress::Failure::Bound { charge: actual, maximum: 0 } if actual == charge)
    );
    assert_eq!(shared.as_ref().as_ptr(), pointer);
    let result =
        Tracker::no_alloc(|| egress::NonEmpty::<_, bound::AtMost<4096>>::try_bound(shared));
    let load = result.expect("admitted resident bound");
    assert_eq!(load.charge(), charge);
    assert_eq!(load.as_inner().as_ref().as_ptr(), pointer);
    assert_eq!(load.into_inner().as_ref(), b"bound-owner");
}
