use dope_core::io::transfer;
use dope_manifold::network::conn::egress;
use dope_net::link::egress::{
    ResidentSize,
    data::{Content, Offset, Payload as _},
};
use dope_test::alloc::Tracker;
use o3::buffer::{
    self,
    hold::Charge,
    pool,
    resident::{self, bound},
    storage,
    write::Sink as _,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn charges_shared() {
    let mut bytes = storage::Owned::try_with(32).expect("body allocation");
    bytes.write_slice(b"ab").expect("body prefix");
    {
        let borrowed = storage::Shared::<resident::State<'_>>::from(bytes.as_ref());
        assert!(borrowed.extent::<true>().resident() == ResidentSize::ZERO);
    }
    let capacity = bytes.capacity();
    let body: Content<'_> = storage::NonEmpty::try_new(bytes).expect("body").into();
    let extent = body.extent::<true>();
    assert_eq!(
        (extent.bytes().get(), extent.resident().get()),
        (2, capacity)
    );
    assert_eq!(
        body.measure::<true>(),
        (2, Charge::from_commit(2, capacity, 1))
    );

    let shared = storage::Shared::try_copy(b"receive-echo").expect("shared owner");
    let expected = buffer::Residency::resident(&shared);
    let original = shared.as_ref().as_ptr();
    let shared = storage::Shared::<resident::State<'_>>::from(shared);
    assert_eq!(shared.extent::<true>().resident().get(), expected);
    let offset = Offset::from_len(transfer::Len::fixed::<3>());
    let tail = shared.resume(offset).expect("echo suffix");
    assert_eq!(tail, b"eive-echo");
    assert_eq!(tail.as_ptr(), original.wrapping_add(3));

    let bytes = b"HTTP/1.1 100 Continue\r\n\r\n";
    let fixed = Tracker::no_alloc(|| egress::NonEmpty::<_>::from_array(bytes));
    assert_eq!(fixed.as_inner().as_ref().as_ptr(), bytes.as_ptr());
    assert_eq!(fixed.geometry().wire().widen().get(), bytes.len());
    assert!(fixed.charge().resident() == ResidentSize::ZERO);
}

#[test]
fn charges_pool() {
    let pool = pool::Pool::try_new(1, 32).expect("egress pool");
    let wire = egress::NonEmpty::fixed(b"hello");
    let body = Tracker::no_alloc(|| wire.try_copy(&pool))
        .expect("slot capacity")
        .expect("free slot");
    assert_eq!(body.as_inner().as_slice(), *wire.as_inner());
    assert_eq!(body.charge(), body.as_inner().extent::<true>());
    assert!(wire.try_copy(&pool).expect("slot capacity").is_none());
    drop(body);
    assert_eq!(pool.available(), 1);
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
