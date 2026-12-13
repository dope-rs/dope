use {
    crate::common::contract::chain::{LANE, SingleLane as _},
    dope_manifold::network::conn::egress::{NonEmpty, metadata::batch},
    dope_net::link::egress::{self, data::Body},
    dope_test::alloc::Tracker,
    o3::{
        base::{Either, cell::region},
        mem::Rejected,
    },
};
#[test]
fn retry_keeps_measurement() {
    let bytes = [1, 2, 3];
    let plan =
        batch::Plan::new(egress::Entries::new(1), egress::Resident::ZERO).expect("one payload");
    for batched in [true, false] {
        region::Seed::scope(&mut (), |seed, ()| {
            let mut token = seed.token();
            let arenas = [(); 2].map(|()| {
                egress::Credit::fixed::<1, 0>()
                    .try_shared::<Body<Either<&[u8], &[u8]>>>(&token)
                    .expect("metadata arena")
            });
            let [queue, spare] = arenas
                .each_ref()
                .map(|a| a.get(LANE).expect("lane").queue());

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
                        egress::Rejection::BatchCapacity {
                            requested,
                            remaining,
                            cause: egress::Shortage::Entries { available, requested: needed },
                        } if requested == measured
                            && remaining == egress::Credit::fixed::<0, 0>()
                            && available == egress::Entries::new(0)
                            && needed == egress::Entries::new(1)
                    ));
                    rejected.load
                } else {
                    assert!(queue.try_insert(&mut token, first).is_ok());
                    let Err(rejected) = queue.try_insert(&mut token, second) else {
                        panic!("full queue accepted second load");
                    };
                    assert!(matches!(rejected.cause, egress::Admission::Storage { .. }));
                    rejected.load
                };
                assert_eq!(queue.is_empty(), batched);
                assert_eq!(
                    load.geometry().wire().into_nonzero().get() as usize,
                    bytes.len()
                );
                assert_eq!(load.as_inner().as_ref().as_ptr(), bytes.as_ptr());
                assert_eq!(load.charge(), measured);

                let dest = if batched { queue } else { spare };
                let mut retry =
                    batch::Draft::try_new(dest, &mut token, plan).expect("batch admission");
                assert!(retry.try_push(load).is_ok());
                assert!(retry.publish().is_ok());
                assert!(!dest.is_empty());
            });
        });
    }
}
