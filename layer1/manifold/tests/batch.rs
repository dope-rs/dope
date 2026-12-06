use {
    common::contract::chain::Payload,
    dope_manifold::network::conn::egress::{
        NonEmpty,
        metadata::{arena, batch},
    },
    dope_net::link::egress::{self, lane},
    dope_test::alloc::Tracker,
    o3::{base::cell::region, mem::Rejected},
    std::{cell::Cell, num::NonZero},
};

pub mod common;

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn retry_keeps_measurement() {
    let bytes = [1, 2, 3];
    let plan =
        batch::Plan::new(egress::Entries::new(1), egress::Resident::ZERO).expect("one payload");
    for batched in [true, false] {
        let lengths = Cell::new(Some(0));
        let charges = Cell::new(Some(0));
        region::Token::scope(|mut token| {
            let store = arena::Store::try_new(
                egress::Config::shared(egress::Credit::fixed::<1, 0>()),
                NonZero::<usize>::MIN,
            )
            .expect("metadata store");
            let arena = arena::Arena::<Payload>::try_new(&token, store).expect("metadata arena");
            let lane = lane::Lane::at(NonZero::<u32>::MIN);
            let queue = arena.get(lane).expect("metadata lane").queue();

            let ((), allocs) = Tracker::usage(|| {
                let [first, second] = [&bytes[..1], &bytes[..]].map(|bytes| {
                    NonEmpty::try_new(Payload {
                        bytes,
                        lengths: &lengths,
                        charges: &charges,
                    })
                    .map_err(Rejected::discard)
                    .expect("nonempty payload")
                });
                assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));
                let load = if batched {
                    let mut draft =
                        batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
                    assert!(draft.try_push(first).is_ok());
                    let charge = second.charge();
                    let (load, reason) = draft
                        .try_push(second)
                        .err()
                        .map(|rejected| (rejected.load, rejected.reason))
                        .expect("full batch");
                    assert!(matches!(
                        reason,
                        egress::Rejection::BatchCapacity { requested, remaining, cause }
                            if requested == charge
                                && remaining == egress::Credit::fixed::<0, 0>()
                                && matches!(cause, egress::Shortage::Entries(deficit)
                                    if *deficit.available() == egress::Entries::new(0)
                                        && *deficit.requested() == egress::Entries::new(1))
                    ));
                    load
                } else {
                    assert!(queue.try_insert(&mut token, first).is_ok());
                    let (load, cause) = queue
                        .try_insert(&mut token, second)
                        .err()
                        .map(|rejected| (rejected.load, rejected.cause))
                        .expect("full queue");
                    assert!(matches!(cause, egress::Admission::Storage { .. }));
                    let front = queue.take_front(&mut token).expect("original owner");
                    assert_eq!(front.into_inner().bytes, &bytes[..1]);
                    load
                };
                assert!(queue.is_empty());
                assert_eq!(
                    load.geometry().wire().into_nonzero().get() as usize,
                    bytes.len()
                );
                assert_eq!(load.as_inner().bytes.as_ptr(), bytes.as_ptr());
                assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));

                let mut retry =
                    batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
                assert!(retry.try_push(load).is_ok());
                assert!(retry.publish().is_ok());
                let front = queue.take_front(&mut token).expect("retried owner");
                assert_eq!(front.into_inner().bytes.as_ptr(), bytes.as_ptr());
                assert!(queue.is_empty());
                assert_eq!((lengths.get(), charges.get()), (Some(2), Some(2)));
            });
            assert_eq!(allocs, (0, 0));
        });
    }
}
