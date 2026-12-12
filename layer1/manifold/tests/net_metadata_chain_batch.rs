use dope_net::link::egress::data::raw::Payload as _;
pub mod common;

use {
    crate::common::contract::chain::{A, B, C, D, Expected as _, Fill as _, LANE, REJECTED},
    dope_manifold::network::conn::egress::{
        NonEmpty,
        metadata::{
            arena::{Arena, Store},
            batch,
        },
    },
    dope_net::link::egress,
    dope_test::alloc::Tracker,
    o3::{base::cell::region, buffer::pool},
    std::num::NonZero,
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn rollback_reuses() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let stored = Store::try_new(
            egress::Config::shared(egress::Credit::fixed::<4, 0>()),
            NonZero::<usize>::MIN,
        )
        .expect("metadata store");
        let arena = Arena::<&[u8]>::try_new(&token, stored).expect("metadata arena");
        let queue = arena.get(LANE).expect("lane").queue();

        Tracker::no_alloc(|| {
            assert!(matches!(queue.try_enqueue(&mut token, A), Ok(())));
            let plan = batch::Plan::new(egress::Entries::new(2), egress::Resident::ZERO)
                .expect("two payloads");
            let b = NonEmpty::try_new(B).expect("nonempty B");
            let c = NonEmpty::try_new(C).expect("nonempty C");
            let mut sink = batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
            sink.try_push(b).expect("first payload");
            sink.try_push(c).expect("second payload");
            assert!(sink.publish().is_ok());
            for want in [A, B, C] {
                let front = queue.take_front(&mut token).expect("published owner");
                let value = front.into_inner();
                assert_eq!(value.as_ptr(), want.as_ptr());
                assert_eq!(value.len(), want.len());
            }

            let plan = batch::Plan::new(egress::Entries::new(3), egress::Resident::ZERO)
                .expect("three payloads");
            let mut sink = batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
            for value in [A, B] {
                let load = NonEmpty::try_new(value).expect("nonempty owner");
                assert!(sink.try_push(load).is_ok());
            }
            let rolled = sink.publish();
            assert!(matches!(
                rolled,
                Err(remaining)
                    if remaining == egress::Credit::fixed::<1, 0>()
            ));
            assert!(queue.is_empty());

            for value in [A, B, C, D] {
                assert!(matches!(queue.try_enqueue(&mut token, value), Ok(())));
            }
            let (denied, cause) = queue
                .try_enqueue(&mut token, REJECTED)
                .err()
                .map(|failure| failure.into_parts())
                .expect("full queue");
            assert_eq!(cause, LANE.capacity::<1, 0>(REJECTED.extent::<true>()));
            assert_eq!(denied.as_ptr(), REJECTED.as_ptr());
            assert_eq!(denied.len(), REJECTED.len());

            for want in [A, B, C, D] {
                let front = queue.take_front(&mut token).expect("published owner");
                assert_eq!(front.into_inner().as_ptr(), want.as_ptr());
            }
            assert!(queue.is_empty());
        });
    });
}

#[test]
fn admission_keeps_queue() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let stored = Store::try_new(
            egress::Config::shared(egress::Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        )
        .expect("metadata store");
        let arena = Arena::<&[u8]>::try_new(&token, stored).expect("metadata arena");
        let queue = arena.get(LANE).expect("lane").queue();

        Tracker::no_alloc(|| {
            let plan = batch::Plan::new(egress::Entries::new(2), egress::Resident::ZERO)
                .expect("two payloads");
            assert!(matches!(batch::Draft::try_new(queue, &mut token, plan),
                Err(cause) if cause == LANE.credit::<2, 0>(1)
            ));
            assert!(queue.is_empty());
        });
    });
}

#[test]
fn resident_once() {
    region::Seed::scope(&mut (), |seed, ()| {
        let mut token = seed.token();
        let bufs = pool::Pool::try_new(2, D.len()).expect("two cursor buffers");
        let bytes = 2 * D.len();
        let stored = Store::try_new(
            egress::Config::shared(egress::Credit::new(
                egress::Entries::new(2),
                egress::Resident::new(bytes as u32),
            )),
            NonZero::<usize>::MIN,
        )
        .expect("metadata store");
        let arena = Arena::<pool::Cursor>::try_new(&token, stored).expect("metadata arena");
        let queue = arena.get(LANE).expect("lane").queue();

        Tracker::no_alloc(|| {
            let plan =
                batch::Plan::new(egress::Entries::new(2), egress::Resident::new(bytes as u32))
                    .expect("resident batch");
            let a = bufs.try_cursor(A).expect("buffer fixture");
            let b = bufs.try_cursor(B).expect("buffer fixture");
            let a = NonEmpty::try_new(a).ok().expect("nonempty A");
            let b = NonEmpty::try_new(b).ok().expect("nonempty B");
            let mut sink = batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
            sink.try_push(a).ok().expect("first payload");
            sink.try_push(b).ok().expect("second payload");
            assert!(sink.publish().is_ok());
        });
        for want in [A, B] {
            let front = queue.take_front(&mut token).expect("published owner");
            assert_eq!(front.into_inner().as_ref(), want);
        }
        assert!(queue.is_empty());
    });
}
