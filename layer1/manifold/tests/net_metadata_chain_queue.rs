use {
    crate::common::contract::chain::{A, B, D, Fill as _, LANE, REJECTED},
    dope_manifold::network::conn::egress::{
        self,
        metadata::arena::{Arena, Store},
    },
    dope_net::link::egress::{
        Admission, Config, Credit, Entries, Rejection, data::raw::Payload as _,
    },
    dope_test::alloc::Tracker,
    o3::{
        base::{Either, cell::region},
        buffer::pool,
    },
    std::{num::NonZero, ptr},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn lane_reject_keeps_owner() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let bufs = pool::Pool::try_new(1, D.len()).expect("cursor pool geometry");
        let stored = Store::try_new(
            Config::shared(Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        )
        .expect("metadata store");
        let arena = Arena::<pool::Cursor>::try_new(&token, stored).expect("metadata arena");
        let queue = arena.get(LANE).expect("lane").queue();
        let value = bufs.try_cursor(D).expect("buffer fixture");
        let charge = value.extent::<true>();

        Tracker::no_alloc(|| {
            let (value, cause) = queue
                .try_enqueue(&mut token, value)
                .err()
                .map(|failure| failure.into_parts())
                .expect("lane capacity");
            assert_eq!(cause, Rejection::LaneCapacity { charge });
            assert_eq!(value.as_ref(), D);
        });
    });
}

#[test]
fn branch_keeps_owner() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let stored = Store::try_new(
            Config::shared(Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        )
        .expect("metadata store");
        let arena = Arena::<Either<&[u8], &[u8]>>::try_new(&token, stored).expect("metadata arena");
        let queue = arena.get(LANE).expect("lane").queue();
        let [first, left, right] = [
            Either::Right(B),
            Either::Left(REJECTED),
            Either::Right(REJECTED),
        ]
        .map(|bytes| egress::NonEmpty::try_new(bytes).expect("nonempty input"));

        Tracker::no_alloc(|| {
            assert!(queue.try_insert(&mut token, first).is_ok());
            for (load, to_left, previous) in [(left, true, B), (right, false, REJECTED)] {
                let (load, cause) = queue
                    .try_insert(&mut token, load)
                    .err()
                    .map(|denied| (denied.load, denied.cause))
                    .expect("full queue");
                assert_eq!(
                    cause,
                    Admission::Storage {
                        lane: LANE,
                        requested: Credit::fixed::<1, 0>(),
                        available: Entries::new(0),
                    }
                );
                let (is_left, value) = match load.into_inner() {
                    Either::Left(value) => (true, value),
                    Either::Right(value) => (false, value),
                };
                assert_eq!(is_left, to_left);
                assert!(ptr::eq(value, REJECTED));
                let front = queue.take_front(&mut token).expect("previous owner");
                assert!(matches!((front.into_inner(), to_left),
                    (Either::Right(value), true) | (Either::Left(value), false)
                        if ptr::eq(value, previous)
                ));
                let retry = egress::NonEmpty::try_new(if is_left {
                    Either::Left(value)
                } else {
                    Either::Right(value)
                })
                .expect("nonempty retry");
                assert!(queue.try_insert(&mut token, retry).is_ok());
            }
            let front = queue.take_front(&mut token).expect("retried right branch");
            assert!(matches!(front.into_inner(), Either::Right(value) if ptr::eq(value, REJECTED)));
        });
    });
}

#[test]
fn front_restore_order() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let stored = Store::try_new(
            Config::shared(Credit::fixed::<2, 0>()),
            NonZero::<usize>::MIN,
        )
        .expect("metadata store");
        let arena = Arena::<&[u8]>::try_new(&token, stored).expect("metadata arena");
        let queue = arena.get(LANE).expect("lane").queue();

        Tracker::no_alloc(|| {
            assert!(matches!(queue.try_enqueue(&mut token, A), Ok(())));
            assert!(matches!(queue.try_enqueue(&mut token, B), Ok(())));

            let front = queue
                .take_front(&mut token)
                .expect("first entry must remain present");
            assert_eq!(front.get().as_ptr(), A.as_ptr());
            assert!(!queue.is_empty());
            front.restore();

            for want in [A, B] {
                let front = queue
                    .take_front(&mut token)
                    .expect("restored entry must remain present");
                let value = front.into_inner();
                assert_eq!(value.as_ptr(), want.as_ptr());
                assert_eq!(value.len(), want.len());
            }
            assert!(queue.is_empty());
        });
    });
}
