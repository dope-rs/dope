pub mod common;

use o3::base::Either;
use std::num::NonZero;

use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::egress::metadata::arena::Store;
use dope_test::alloc::Tracker;
use dope_manifold::network::connection::egress::metadata::arena::Arena;
use o3::{base::cell::region, buffer::pool};

use crate::common::chain::{A, B, D, Fill as _, LANE, REJECTED};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn lane_reject_keeps_owner() {
    region::Token::scope(|mut token| {
        let bufs = (pool::Pool::try_new(1, D.len())).expect("cursor pool geometry must fit");
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena = Arena::<pool::Cursor>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = LANE;
        let slot = (arena.get(lane)).expect("metadata lane must exist");
        let queue = slot.queue();
        let value = bufs.try_cursor(D).expect("buffer fixture");
        let charge = dope_net::link::egress::Charge::of(&value);

        let ((), alloc) = Tracker::usage(|| {
            let denied = queue.try_enqueue(&mut token, value);
            assert!(matches!(denied, Err(_)));
            if let Err(denied) = denied {
                assert!(matches!(
                    *denied.error(),
                    dope_net::link::egress::Rejection::LaneCapacity { charge: got } if got == charge
                ));
                assert_eq!(denied.into_parts().0.as_ref(), D);
            }
        });

        assert_eq!(alloc, (0, 0));
    });
}

#[test]
fn branch_keeps_owner() {
    region::Token::scope(|mut token| {
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena =
            Arena::<Either<&'static [u8], &'static [u8]>>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = LANE;
        let slot = (arena.get(lane)).expect("metadata lane must exist");
        let queue = slot.queue();
        let first = egress::NonEmpty::try_new(B)
            .ok().expect("nonempty first input");
        let left = egress::NonEmpty::try_new(REJECTED)
            .ok().expect("nonempty left input");
        let right = egress::NonEmpty::try_new(REJECTED)
            .ok().expect("nonempty right input");

        let ((), alloc) = Tracker::usage(|| {
            assert!(queue.try_insert(&mut token, first.into_right::<&'static [u8]>()).is_ok());
            let denied = queue.try_insert(&mut token, left.into_left::<&'static [u8]>());
            let denied = denied.expect_err("occupied branch must reject");
            assert!(
                denied.cause
                    == dope_net::link::egress::Admission::Storage {
                        lane,
                        requested: dope_net::link::egress::Credit::fixed::<1, 0>(),
                        available: dope_net::link::egress::Entries::new(0),
                    }
            );
            let Either::Left(left) = denied.load.split() else {
                panic!("left payload");
            };
            assert_eq!(left.as_inner().as_ptr(), REJECTED.as_ptr());
            let front =
                (queue.take_front(&mut token)).expect("right branch entry must remain present");
            assert!(matches!(
                front.into_inner(),
                Either::Right(value) if value.as_ptr() == B.as_ptr()
            ));

            assert!(queue.try_insert(&mut token, left.into_left::<&'static [u8]>()).is_ok());
            let denied = queue.try_insert(&mut token, right.into_right::<&'static [u8]>());
            let denied = denied.expect_err("occupied branch must reject");
            assert!(
                denied.cause
                    == dope_net::link::egress::Admission::Storage {
                        lane,
                        requested: dope_net::link::egress::Credit::fixed::<1, 0>(),
                        available: dope_net::link::egress::Entries::new(0),
                    }
            );
            let Either::Right(right) = denied.load.split() else {
                panic!("right payload");
            };
            assert_eq!(right.as_inner().as_ptr(), REJECTED.as_ptr());
            let front =
                (queue.take_front(&mut token)).expect("left branch entry must remain present");
            assert!(matches!(
                front.into_inner(),
                Either::Left(value) if value.as_ptr() == REJECTED.as_ptr()
            ));
            assert!(queue.try_insert(&mut token, right.into_right::<&'static [u8]>()).is_ok());
            let front =
                (queue.take_front(&mut token)).expect("retried right branch must remain present");
            assert!(matches!(front.into_inner(), Either::Right(value)
                if value.as_ptr() == REJECTED.as_ptr()));
        });

        assert_eq!(alloc, (0, 0));
    });
}

#[test]
fn front_restore_order() {
    region::Token::scope(|mut token| {
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<2, 0>()),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena = Arena::<&[u8]>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = LANE;
        let slot = (arena.get(lane)).expect("metadata lane must exist");
        let queue = slot.queue();

        let ((), alloc) = Tracker::usage(|| {
            assert!(matches!(
                queue.try_enqueue(&mut token, A),
                Ok(())
            ));
            assert!(matches!(
                queue.try_enqueue(&mut token, B),
                Ok(())
            ));

            let front = (queue.take_front(&mut token)).expect("first entry must remain present");
            assert_eq!(front.get().as_ptr(), A.as_ptr());
            assert!(!queue.is_empty());
            front.restore();

            for want in [A, B] {
                let front =
                    (queue.take_front(&mut token)).expect("restored entry must remain present");
                let value = front.into_inner();
                assert_eq!(value.as_ptr(), want.as_ptr());
                assert_eq!(value.len(), want.len());
            }
            assert!(queue.is_empty());
        });

        assert_eq!(alloc, (0, 0));
    });
}
