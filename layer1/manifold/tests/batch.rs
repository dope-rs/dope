use {
    common::contract::chain::Payload,
    dope_manifold::network::conn::egress::{
        NonEmpty,
        metadata::{arena, batch},
    },
    dope_net::link::egress::{self, lane},
    dope_test::alloc::Tracker,
    o3::base::cell::region,
    std::{cell::Cell, num::NonZero},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retry_keeps_measurement() {
    let bytes = [1, 2, 3];
    let lengths = Cell::new(Some(0));
    let charges = Cell::new(Some(0));
    region::Token::scope(|mut token| {
        let store = arena::Store::try_new(
            egress::Config::shared(egress::Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        );
        let store = (store).expect("required fixture outcome");
        let arena = arena::Arena::<Payload>::try_new(&token, store);
        let arena = (arena).expect("required fixture outcome");
        let lane = arena.get(lane::Lane::at(NonZero::<u32>::MIN));
        assert!(lane.is_some());
        let Some(lane) = lane else { return };
        let queue = lane.queue();
        let plan = batch::Plan::new(egress::Entries::new(1), egress::Resident::new(0));
        let plan = (plan).expect("required fixture outcome");

        let ((), allocs) = Tracker::usage(|| {
            let first = NonEmpty::try_new(Payload {
                bytes: &bytes[..1],
                lengths: &lengths,
                charges: &charges,
            });
            let second = NonEmpty::try_new(Payload {
                bytes: &bytes,
                lengths: &lengths,
                charges: &charges,
            });
            assert!(first.is_ok() && second.is_ok());
            let (Ok(first), Ok(second)) = (first, second) else {
                return;
            };
            assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));

            let charge = second.charge();
            let mut sink = batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
            sink.try_push(first).ok().expect("first payload");
            let Err(rejected) = sink.try_push(second) else {
                panic!("batch accepted excess payload");
            };
            drop(sink);
            assert!(queue.is_empty());
            assert!(matches!(
                rejected.reason,
                egress::Rejection::BatchCapacity { requested, remaining, cause }
                    if requested == charge
                        && remaining == egress::Credit::fixed::<0, 0>()
                        && matches!(cause, egress::Shortage::Entries(deficit)
                            if *deficit.available() == egress::Entries::new(0)
                                && *deficit.requested() == egress::Entries::new(1))
            ));
            assert_eq!(
                rejected.load.geometry().wire().into_nonzero().get() as usize,
                bytes.len()
            );
            assert_eq!(rejected.load.as_inner().bytes.as_ptr(), bytes.as_ptr());
            assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));

            let mut retry =
                batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
            retry.try_push(rejected.load).ok().expect("retried payload");
            assert!(retry.publish().is_ok());
            let front = queue.take_front(&mut token);
            assert!(front.is_some());
            let Some(front) = front else { return };
            assert_eq!(front.into_inner().bytes.as_ptr(), bytes.as_ptr());
            assert!(queue.is_empty());
            assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));
        });
        assert_eq!(allocs, (0, 0));
    });
}

#[test]
fn insert_keeps_measurement() {
    let bytes = [1, 2, 3];
    let lengths = Cell::new(Some(0));
    let charges = Cell::new(Some(0));
    region::Token::scope(|mut token| {
        let store = arena::Store::try_new(
            egress::Config::shared(egress::Credit::fixed::<1, 0>()),
            NonZero::<usize>::MIN,
        );
        let store = (store).expect("required fixture outcome");
        let arena = arena::Arena::<Payload>::try_new(&token, store);
        let arena = (arena).expect("required fixture outcome");
        let lane = arena.get(lane::Lane::at(NonZero::<u32>::MIN));
        assert!(lane.is_some());
        let Some(lane) = lane else { return };
        let queue = lane.queue();
        let plan = batch::Plan::new(egress::Entries::new(1), egress::Resident::new(0));
        let plan = (plan).expect("required fixture outcome");

        let ((), allocs) = Tracker::usage(|| {
            let first = NonEmpty::try_new(Payload {
                bytes: &bytes[..1],
                lengths: &lengths,
                charges: &charges,
            })
            .ok()
            .expect("nonempty payload");
            let second = NonEmpty::try_new(Payload {
                bytes: &bytes,
                lengths: &lengths,
                charges: &charges,
            })
            .ok()
            .expect("nonempty payload");
            assert!(queue.try_insert(&mut token, first).is_ok());
            let Err(rejected) = queue.try_insert(&mut token, second) else {
                panic!("full queue accepted payload");
            };
            assert!(matches!(rejected.cause, egress::Admission::Storage { .. }));
            let load = rejected.load;
            assert_eq!(load.as_inner().bytes.as_ptr(), bytes.as_ptr());
            assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));

            {
                let front = queue.take_front(&mut token);
                assert!(front.is_some());
                let Some(front) = front else { return };
                assert_eq!(front.into_inner().bytes, &bytes[..1]);
            }
            let mut retry =
                batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
            retry.try_push(load).ok().expect("retried payload");
            assert!(retry.publish().is_ok());
            let front = queue.take_front(&mut token);
            assert!(front.is_some());
            let Some(front) = front else { return };
            assert_eq!(front.into_inner().bytes.as_ptr(), bytes.as_ptr());
            assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));
            assert!(queue.is_empty());
        });
        assert_eq!(allocs, (0, 0));
    });
}
