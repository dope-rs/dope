use dope_manifold::network::conn::egress;
use dope_net::link::egress::{Charge, ResidentSize};
use dope_test::alloc::Tracker;
use o3::base::Either;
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
    assert!(Charge::of(&borrowed).resident() == ResidentSize::ZERO);

    let shared = (storage::Shared::try_copy(b"shared-egress"))
        .expect("the shared egress fixture must fit storage");
    let expected = buffer::Residency::resident(&shared);
    let shared = storage::Shared::<resident::State<'_>>::from(shared);
    assert_eq!(Charge::of(&shared).resident().get(), expected);

    let bytes = b"HTTP/1.1 100 Continue\r\n\r\n";
    let (fixed, alloc) = Tracker::usage(|| egress::NonEmpty::<_>::from_array(bytes));
    assert_eq!(alloc, (0, 0));
    assert_eq!(fixed.as_inner().as_ref().as_ptr(), bytes.as_ptr());
    assert_eq!(fixed.geometry().wire().widen().get(), bytes.len());
    assert!(fixed.charge().resident() == ResidentSize::ZERO);
    let left = fixed.into_left::<storage::Shared<resident::State<'_>>>();
    assert_eq!(left.geometry().wire().widen().get(), bytes.len());
    assert!(left.charge().resident() == ResidentSize::ZERO);
}

#[test]
fn nonempty_rejection() {
    let shared =
        storage::Shared::try_copy(b"bound-owner").expect("the response fixture must fit storage");
    let pointer = shared.as_ref().as_ptr();
    let charge = Charge::of(&shared);
    let (result, alloc) =
        Tracker::usage(|| egress::NonEmpty::<_, bound::AtMost<0>>::try_bound(shared));
    assert_eq!(alloc, (0, 0));
    let (shared, cause) = result.err().expect("bound rejection").into_parts();
    assert!(
        matches!(cause, egress::Failure::Bound { charge: actual, maximum: 0 } if actual == charge)
    );
    assert_eq!(shared.as_ref().as_ptr(), pointer);
    let (result, alloc) =
        Tracker::usage(|| egress::NonEmpty::<_, bound::AtMost<4096>>::try_bound(shared));
    assert_eq!(alloc, (0, 0));
    let bound = result.ok().expect("admitted resident bound");
    let (split, alloc) = Tracker::usage(|| {
        bound
            .into_right::<storage::Shared<resident::State<'_>>>()
            .into_unbound()
            .split()
    });
    assert_eq!(alloc, (0, 0));
    let load = match split {
        Either::Right(load) => Some(load),
        Either::Left(_) => None,
    }
    .expect("right payload");
    assert_eq!(load.charge(), charge);
    assert_eq!(load.as_inner().as_ref().as_ptr(), pointer);
    assert_eq!(load.into_inner().as_ref(), b"bound-owner");
}

#[test]
fn nonempty_sum_variant() {
    for right in [false, true] {
        let bytes = b"borrowed-owner";
        let load = egress::NonEmpty::<_, bound::AtMost<0>>::from_array(bytes);
        let count = load.geometry().wire();
        let charge = load.charge();
        let (bound, alloc) = Tracker::usage(|| {
            if right {
                load.into_right::<storage::Shared<resident::State<'_>>>()
            } else {
                load.into_left::<storage::Shared<resident::State<'_>>>()
            }
        });
        assert_eq!(alloc, (0, 0));
        let (split, alloc) = Tracker::usage(|| bound.into_unbound().split());
        assert_eq!(alloc, (0, 0));
        let load = match split {
            Either::Left(load) => {
                assert!(!right);
                load
            }
            Either::Right(load) => {
                assert!(right);
                load
            }
        };
        assert_eq!(load.geometry().wire(), count);
        assert_eq!(load.charge(), charge);
        assert_eq!(load.as_inner().as_ref().as_ptr(), bytes.as_ptr());
    }
}
