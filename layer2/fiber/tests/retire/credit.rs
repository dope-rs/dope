use dope::{core::driver::settings::Config, manifold::timing::Throughput};
use dope_fiber::reply::{
    recv::Accepted,
    store::{LaneIndex, Pending, Push},
    usage::{Acquire, Capacity, InsertError, Resource},
};
use dope_test::{harness::Executor, reclaim::Events};
use o3::base::cell::region;
use std::task::Poll;


use crate::common::storage::replies::{
    builds::{SCALAR, Scalar},
    support::{self, Cause, Counted, Drops, Maintenance, Setup},
};

#[test]
fn deferral_holds_credit() {
    let failures = Drops::new();
    let values = Drops::new();
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let arena =
            Setup::try_arena::<Counted>(&issue, seed, [1, 2], [[1; 3]; 2]).expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let source = Counted::try_receiver(lane, &mut token, &mut issue).expect("reply");
        let mut failure = Counted::from(&Cause::new(7, &failures));
        failure.bytes = 1;
        assert!(
            Push::new(lane, &mut token)
                .try_failure()
                .expect("attached front")
                .try_fail(failure)
                .is_ok()
        );
        let next = Counted::try_receiver(lane, &mut token, &mut issue).expect("reply");
        assert_eq!(failures.count(), 0);
        let Err(InsertError::Backpressure { value, cause }) =
            Push::new(lane, &mut token).try_push(Counted::mixed(&values))
        else {
            panic!("failure credit")
        };
        assert_eq!(cause, Setup::blocked(Resource::Bytes, 1));
        let Poll::Ready(Err(failure)) = source.poll_unit(&mut token, None) else {
            panic!("deferred failure")
        };
        source.retire();
        assert_eq!(failure.failure, Some(7));
        assert_eq!(failures.count(), 0);
        assert!(Push::new(lane, &mut token).try_push(value).is_ok());
        drop(failure);
        next.retire();
    });
    assert_eq!(failures.count(), 1);
}

#[test]
fn terminal_follows_values() {
    let drops = &Drops::new();
    let mut reports = Events(Vec::with_capacity(1));
    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |session, _: &mut (), seed| {
            let (token, issue) = session.driver().regions_mut();
            let limit = 2 * SCALAR.len() + 1;
            let arena = Setup::try_arena::<Scalar>(issue, seed, [1, 1], [[4, limit, 4]; 2])
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let response = lane
                .try_register(token, issue, [Accepted::Complete], ((), None))
                .expect("reply");
            for _ in 0..2 {
                assert!(
                    Push::new(lane, token)
                        .try_push(Scalar {
                            bytes: SCALAR,
                            drops
                        })
                        .is_ok()
                );
            }
            let mut failure = Counted::from(&Cause::new(7, drops));
            failure.bytes = 2;
            let Err((mut failure, Acquire::Capacity(cause))) = Push::new(lane, token)
                .try_failure()
                .expect("attached front")
                .try_fail(failure)
            else {
                panic!("terminal limit")
            };
            assert_eq!(
                cause,
                Capacity::Limit {
                    resource: Resource::Bytes,
                    current: 2 * SCALAR.len(),
                    added: 2,
                    limit,
                }
            );
            assert_eq!(drops.count(), 0);
            failure.bytes = 0;
            assert!(
                Push::new(lane, token)
                    .try_failure()
                    .expect("attached front")
                    .try_fail(failure)
                    .is_ok()
            );
            let mut response = Pending::from(response);
            for expected in 1..=2 {
                let Poll::Ready(Ok(Some(row))) =
                    response.poll_stream::<support::Error>(token, None)
                else {
                    panic!("queued row")
                };
                assert_eq!(row.get().bytes, SCALAR);
                drop(row);
                assert_eq!(drops.count(), expected);
            }
            assert!(matches!(
                response.poll_stream::<support::Error>(token, None),
                Poll::Ready(Err(support::Error::Failed(Some(7))))
            ));
            response.retire_group();
            Maintenance::new(&arena)
                .try_check(session, [0])
                .expect("release");
            let (token, issue) = session.driver().regions_mut();
            lane.try_register(token, issue, [Accepted::Payload], ((), None))
                .expect("reply")
                .retire();
        })
        .expect("driver lifecycle");
    reports.assert_stop();
    assert_eq!(drops.count(), 3);
}
