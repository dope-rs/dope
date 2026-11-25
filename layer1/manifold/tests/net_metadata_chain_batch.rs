pub mod common;

use std::num::NonZero;

use dope_manifold::network::connection::egress;
use dope_manifold::network::connection::egress::metadata::arena::Store;
use dope_test::alloc::Tracker;
use dope_manifold::network::connection::egress::metadata::{arena::Arena, batch};
use o3::{base::cell::region, buffer::pool};

use crate::common::chain::{A, B, C, D, Expected as _, Fill as _, LANE, REJECTED};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rollback_reuses() {
    region::Token::scope(|mut token| {
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<4, 0>()),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena = Arena::<&[u8]>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = arena.get(LANE).expect("lane");
        let queue = lane.queue();

        let ((), alloc) = Tracker::usage(|| {
            assert!(matches!(
                queue.try_enqueue(&mut token, A),
                Ok(())
            ));
            let plan = batch::Plan::new(dope_net::link::egress::Entries::new(2), dope_net::link::egress::Resident::new(0));
            let plan = (plan).expect("required fixture outcome");
            let b = egress::NonEmpty::try_new(B).ok().expect("nonempty B");
            let c = egress::NonEmpty::try_new(C).ok().expect("nonempty C");
            let mut sink = queue.try_batch(&mut token, plan).expect("batch admission");
            sink.try_push(b).ok().expect("first payload");
            sink.try_push(c).ok().expect("second payload");
            assert!(sink.publish().is_ok());
            for want in [A, B, C] {
                let front = queue.take_front(&mut token).expect("published owner");
                let value = front.into_inner();
                assert_eq!(value.as_ptr(), want.as_ptr());
                assert_eq!(value.len(), want.len());
            }

            let plan = batch::Plan::new(dope_net::link::egress::Entries::new(3), dope_net::link::egress::Resident::new(0));
            let plan = (plan).expect("required fixture outcome");
            let mut sink = queue.try_batch(&mut token, plan).expect("batch admission");
            for value in [A, B] {
                let load = egress::NonEmpty::try_new(value).ok().expect("nonempty owner");
                assert!(sink.try_push(load).is_ok());
            }
            let rolled = sink.publish();
            assert!(matches!(
                rolled,
                Err(remaining)
                    if remaining == dope_net::link::egress::Credit::fixed::<1, 0>()
            ));
            assert!(queue.is_empty());

            for value in [A, B, C, D] {
                assert!(matches!(
                    queue.try_enqueue(&mut token, value),
                    Ok(())
                ));
            }
            let denied = queue.try_enqueue(&mut token, REJECTED);
            let Err(denied) = denied else {
                panic!("full queue must reject admission");
            };
            assert!(*denied.error() == LANE.capacity::<1, 0>(dope_net::link::egress::Charge::of(&REJECTED)));
            let denied = denied.into_parts().0;
            assert_eq!(denied.as_ptr(), REJECTED.as_ptr());
            assert_eq!(denied.len(), REJECTED.len());

            for want in [A, B, C, D] {
                let front = queue.take_front(&mut token).expect("published owner");
                assert_eq!(front.into_inner().as_ptr(), want.as_ptr());
            }
            assert!(queue.is_empty());
        });

        assert_eq!(alloc, (0, 0));
    });
}

#[test]
fn admission_preserves_queue() {
    region::Token::scope(|mut token| {
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena = Arena::<&[u8]>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = arena.get(LANE).expect("lane");
        let queue = lane.queue();

        let ((), alloc) = Tracker::usage(|| {
            let plan = batch::Plan::new(dope_net::link::egress::Entries::new(2), dope_net::link::egress::Resident::new(0));
            let plan = (plan).expect("required fixture outcome");
            let denied = queue.try_batch(&mut token, plan);
            let Err(cause) = denied else {
                panic!("batch admission must reject");
            };
            assert!(cause == LANE.credit::<2, 0>(1));
            assert!(queue.is_empty());
        });

        assert_eq!(alloc, (0, 0));
    });
}

#[test]
fn discard_rolls_back() {
    region::Token::scope(|mut token| {
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::fixed::<2, 0>()),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena = Arena::<&[u8]>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = arena.get(LANE).expect("lane");
        let queue = lane.queue();

        let ((), alloc) = Tracker::usage(|| {
            let plan = batch::Plan::new(dope_net::link::egress::Entries::new(2), dope_net::link::egress::Resident::new(0));
            let plan = (plan).expect("required fixture outcome");
            let mut sink = queue.try_batch(&mut token, plan).expect("batch admission");
            for value in [A, B] {
                let load = egress::NonEmpty::try_new(value).ok().expect("nonempty owner");
                assert!(sink.try_push(load).is_ok());
            }
            drop(sink);
            assert!(queue.is_empty());

            for value in [C, D] {
                assert!(matches!(
                    queue.try_enqueue(&mut token, value),
                    Ok(())
                ));
            }
            for want in [C, D] {
                let front = queue.take_front(&mut token).expect("published owner");
                assert_eq!(front.into_inner().as_ptr(), want.as_ptr());
            }
        });

        assert_eq!(alloc, (0, 0));
    });
}

#[test]
fn resident_once() {
    region::Token::scope(|mut token| {
        let bufs = pool::Pool::try_new(2, D.len());
        let bufs = (bufs).expect("required fixture outcome");
        let bytes = 2 * D.len();
        let stored = Store::try_new(
            dope_net::link::egress::Config::shared(dope_net::link::egress::Credit::new(
                dope_net::link::egress::Entries::new(2),
                dope_net::link::egress::Resident::new(bytes as u32),
            )),
            NonZero::<usize>::MIN,
        );
        let stored = (stored).expect("required fixture outcome");
        let arena = Arena::<pool::Cursor>::try_new(&token, stored);
        let arena = (arena).expect("required fixture outcome");
        let lane = arena.get(LANE).expect("lane");
        let queue = lane.queue();

        let ((), alloc) = Tracker::usage(|| {
            let plan =
                batch::Plan::new(dope_net::link::egress::Entries::new(2), dope_net::link::egress::Resident::new(bytes as u32));
            let plan = (plan).expect("required fixture outcome");
            let a = bufs.try_cursor(A).expect("buffer fixture");
            let b = bufs.try_cursor(B).expect("buffer fixture");
            let a = egress::NonEmpty::try_new(a).ok().expect("nonempty A");
            let b = egress::NonEmpty::try_new(b).ok().expect("nonempty B");
            let mut sink = queue.try_batch(&mut token, plan).expect("batch admission");
            sink.try_push(a).ok().expect("first payload");
            sink.try_push(b).ok().expect("second payload");
            assert!(sink.publish().is_ok());
        });
        assert_eq!(alloc, (0, 0));
        for want in [A, B] {
            let front = queue.take_front(&mut token).expect("published owner");
            assert_eq!(front.into_inner().as_ref(), want);
        }
        assert!(queue.is_empty());
    });
}
