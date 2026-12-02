use dope_manifold::network::connection::egress;
use o3::base::Either;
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
    assert!(dope_net::link::egress::Charge::of(&borrowed).resident() == dope_net::link::egress::ResidentSize::ZERO);

    let shared = (storage::Shared::try_copy(b"shared-egress"))
        .expect("the shared egress fixture must fit storage");
    let expected = buffer::Residency::resident(&shared);
    let shared = storage::Shared::<resident::State<'_>>::from(shared);
    assert_eq!(dope_net::link::egress::Charge::of(&shared).resident().get(), expected);

    let bytes = b"HTTP/1.1 100 Continue\r\n\r\n";
    let (fixed, alloc) = Tracker::usage(|| egress::NonEmpty::from_array(bytes));
    assert_eq!(alloc, (0, 0));
    assert_eq!(fixed.as_inner().as_ref().as_ptr(), bytes.as_ptr());
    assert_eq!(fixed.geometry().wire().widen().get(), bytes.len());
    assert!(fixed.charge().resident() == dope_net::link::egress::ResidentSize::ZERO);
    let left = fixed.into_left::<storage::Shared<resident::State<'_>>>();
    assert_eq!(left.geometry().wire().widen().get(), bytes.len());
    assert!(left.charge().resident() == dope_net::link::egress::ResidentSize::ZERO);
}

#[test]
fn nonempty_rejection() {
    let shared =
        storage::Shared::try_copy(b"bound-owner").expect("the response fixture must fit storage");
    let pointer = shared.as_ref().as_ptr();
    let load = egress::NonEmpty::try_new(shared).ok().expect("the response is nonempty");
    let count = load.geometry().wire();
    let charge = load.charge();
    let (result, alloc) = Tracker::usage(|| load.try_bound::<bound::AtMost<0>>());
    assert_eq!(alloc, (0, 0));
    let rejected = result.err().expect("assertion failed: result.is_err()");
    let (load, maximum) = rejected.into_parts();
    assert_eq!(maximum, dope_net::link::egress::ResidentSize::ZERO);
    assert_eq!(load.geometry().wire(), count);
    assert_eq!(load.charge(), charge);
    assert_eq!(load.as_inner().as_ref().as_ptr(), pointer);
    let (result, alloc) = Tracker::usage(|| load.try_bound::<bound::AtMost<4096>>());
    assert_eq!(alloc, (0, 0));
    assert!(result.is_ok());
    let Ok(bound) = result else { return };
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
    assert_eq!(load.geometry().wire(), count);
    assert_eq!(load.charge(), charge);
    assert_eq!(load.as_inner().as_ref().as_ptr(), pointer);
    assert_eq!(load.into_inner().as_ref(), b"bound-owner");
}

#[test]
fn nonempty_unbounded() {
    let shared = storage::Shared::try_copy(b"unbounded-owner")
        .expect("the response fixture must fit storage");
    let pointer = shared.as_ref().as_ptr();
    let load = egress::NonEmpty::try_new(shared).ok().expect("the response is nonempty");
    let count = load.geometry().wire();
    let charge = load.charge();
    let (result, alloc) = Tracker::usage(|| load.try_bound::<bound::Unbounded>());
    assert_eq!(alloc, (0, 0));
    assert!(result.is_ok());
    let Ok(bound) = result else { return };
    let (load, alloc) = Tracker::usage(|| bound.into_unbound());
    assert_eq!(alloc, (0, 0));
    assert_eq!(load.geometry().wire(), count);
    assert_eq!(load.charge(), charge);
    assert_eq!(load.into_inner().as_ref().as_ptr(), pointer);
}

#[test]
fn nonempty_sum_variant() {
    for right in [false, true] {
        let bytes = b"borrowed-owner";
        let load = egress::NonEmpty::from_array(bytes);
        let count = load.geometry().wire();
        let charge = load.charge();
        let (result, alloc) = Tracker::usage(|| {
            let load = if right {
                load.into_right::<storage::Shared<resident::State<'_>>>()
            } else {
                load.into_left::<storage::Shared<resident::State<'_>>>()
            };
            load.try_bound::<bound::AtMost<0>>()
        });
        assert_eq!(alloc, (0, 0));
        assert!(result.is_ok());
        let Ok(bound) = result else { return };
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
