use {
    common::contract::chain::{LANE, SingleLane as _},
    dope_manifold::network::conn::egress::{NonEmpty, metadata::batch},
    dope_net::link::egress::{self, data::Body},
    dope_test::alloc::Tracker,
    o3::{
        base::{Either, cell::region},
        mem::Rejected,
    },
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
        region::Seed::scope(&mut (), |seed, ()| {
            let mut token = seed.token();
            let arena = egress::Credit::fixed::<1, 0>()
                .try_shared::<Body<Either<&[u8], &[u8]>>>(&token)
                .expect("metadata arena");
            let queue = arena.get(LANE).expect("metadata lane").queue();

            Tracker::no_alloc(|| {
                let [first, second] = [&bytes[..1], &bytes[..]].map(|bytes| {
                    NonEmpty::try_new(Either::Left(bytes))
                        .map_err(Rejected::discard)
                        .expect("nonempty payload")
                        .owned()
                });
                let measured = second.charge();
                let load = if batched {
                    let mut draft =
                        batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
                    assert!(draft.try_push(first).is_ok());
                    let Err(rejected) = draft.try_push(second) else {
                        panic!("full batch accepted second load");
                    };
                    assert!(matches!(
                        rejected.reason,
                        egress::Rejection::BatchCapacity { requested, remaining, cause }
                            if requested == measured
                                && remaining == egress::Credit::fixed::<0, 0>()
                                && matches!(cause, egress::Shortage::Entries(deficit)
                                    if *deficit.available() == egress::Entries::new(0)
                                        && *deficit.requested() == egress::Entries::new(1))
                    ));
                    rejected.load
                } else {
                    assert!(queue.try_insert(&mut token, first).is_ok());
                    let Err(rejected) = queue.try_insert(&mut token, second) else {
                        panic!("full queue accepted second load");
                    };
                    assert!(matches!(rejected.cause, egress::Admission::Storage { .. }));
                    let front = queue.take_front(&mut token).expect("original owner");
                    assert_eq!(front.into_inner().as_ref(), &bytes[..1]);
                    rejected.load
                };
                assert!(queue.is_empty());
                assert_eq!(
                    load.geometry().wire().into_nonzero().get() as usize,
                    bytes.len()
                );
                assert_eq!(load.as_inner().as_ref().as_ptr(), bytes.as_ptr());
                assert_eq!(load.charge(), measured);

                let mut retry =
                    batch::Draft::try_new(queue, &mut token, plan).expect("batch admission");
                assert!(retry.try_push(load).is_ok());
                assert!(retry.publish().is_ok());
                let front = queue.take_front(&mut token).expect("retried owner");
                assert_eq!(front.into_inner().as_ref().as_ptr(), bytes.as_ptr());
                assert!(queue.is_empty());
            });
        });
    }
}
