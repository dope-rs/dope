use dope::{
    core::driver::{
        schedule::{self, ready::Readiness},
        settings::Config,
    },
    manifold::timing::Throughput,
};
use dope_fiber::reply::{
    Progress, Work,
    order::{Depth, Front},
    recv::Accepted,
    store::{LaneIndex, Pending, Push},
    usage::{InsertError, Resource},
};
use dope_test::{alloc::Tracker, harness::Executor, reclaim::Events, turn::Harness};


use crate::common::storage::replies::{
    builds::Scalar,
    support::{Cause, Counted, Drops, Error, Maintenance, Setup},
};
use std::task::Poll;


#[test]
fn retry_after_cancel() {
    let drops = Drops::new();
    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |session, _: &mut (), seed| {
            let (_, context, control) = session.split();
            let root = Harness::try_root(context.driver_ref()).expect("ready slot");
            let (token, issue) = context.context().regions_mut();
            let arena = Setup::try_arena::<Scalar<[u8; 1]>>(issue, seed, [1, 4], [[4, 1, 4]; 2])
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            lane.bind_retire(root.target());
            let mut source = Pending::from(
                lane.try_register(token, issue, [Accepted::Payload], ((), None))
                    .expect("reply"),
            );
            let value = || Scalar {
                bytes: *b"x",
                drops: &drops,
            };
            assert!(Push::new(lane, token).try_push(value()).is_ok());
            Push::new(lane, token).complete();
            let Poll::Ready(Ok(Some(row))) = source.poll_first::<Error>(token, None) else {
                panic!("retained row")
            };
            source.retire_group();
            assert!(matches!(root.take(), Readiness::Ready));

            let blocked = lane
                .try_register(token, issue, [Accepted::Payload], ((), None))
                .expect("blocked");
            assert_eq!(lane.depth(token).get(), 1);
            let next = lane
                .try_register(token, issue, [Accepted::Payload], ((), None))
                .expect("next");
            let Err(InsertError::Backpressure { value, cause }) =
                Push::new(lane, token).try_push(value())
            else {
                panic!("byte backpressure")
            };
            assert_eq!(cause, Setup::blocked(Resource::Bytes, 1));
            assert_eq!(drops.count(), 0);
            blocked.retire();
            assert!(matches!(root.take(), Readiness::Ready));
            let Err(InsertError::Backpressure { value, cause }) =
                Push::new(lane, token).try_push(value)
            else {
                panic!("activation must reblock before retirement")
            };
            assert_eq!(cause, Setup::blocked(Resource::Bytes, 1));
            for resumed in [false, true, false] {
                let turn = control.begin();
                assert!(arena.maintain(turn.turn().app(), token).is_none());
                assert_eq!(matches!(root.take(), Readiness::Ready), resumed);
            }
            assert!(arena.work() == Work::Idle);
            assert!(matches!(
                Push::new(lane, token).try_failure(),
                Err(Front::Detached)
            ));
            let error = Push::new(lane, token).try_push(value);
            assert!(matches!(
                &error,
                Err(InsertError::Front {
                    front: Front::Detached,
                    ..
                })
            ));
            assert_eq!(drops.count(), 0);
            drop(error);
            assert_eq!(drops.count(), 1);
            assert_eq!(lane.depth(token).get(), 2);
            assert_eq!(Push::new(lane, token).complete().get(), 1);
            assert!(Push::new(lane, token).front() == Front::Open);
            assert!(Push::new(lane, token).complete() == Depth::ZERO);
            assert!(Push::new(lane, token).front() == Front::Empty);
            next.retire();
            drop(row);
            assert!(matches!(root.take(), Readiness::Ready));
            Maintenance::new(&arena)
                .try_drain(session)
                .expect("retire blocked reply");
            assert_eq!(arena.inflight().get(), 0);
        })
        .expect("driver lifecycle");
    reports.assert_stops();
    assert_eq!(drops.count(), 2);
}

#[test]
fn drops_one_per_step() {
    for (values, close, release) in [
        (3, None, 4),
        (0, Some(1), 2),
        (4, Some(1), 4),
        (4, Some(4), 5),
    ] {
        let drops = Drops::new();
        let failures = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |core, _: &mut (), seed| {
                let (_, driver, control) = core.split();
                let (token, issue) = driver.context().regions_mut();
                let arena = Setup::try_arena::<Counted>(issue, seed, [1, 4], [[4, 1, 4]; 2])
                    .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                let reply = Counted::try_receiver(lane, token, issue).expect("reply");
                assert_eq!(lane.depth(token).get(), 1);
                for _ in 0..values {
                    assert!(
                        Push::new(lane, token)
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                if close.is_none() {
                    assert!(
                        Push::new(lane, token)
                            .try_failure()
                            .expect("attached front")
                            .try_fail(Counted::mixed(&failures))
                            .is_ok()
                    );
                }
                reply.retire();
                assert_eq!(arena.inflight().get(), 1);
                assert_eq!((drops.count(), failures.count()), (0, 0));
                assert!(arena.work() == Work::Pending);
                for step in 1..release {
                    {
                        let turn = control.begin();
                        assert!(arena.maintain(turn.turn().app(), token).is_none());
                        assert_eq!((drops.count(), failures.count()), (step.min(values), 0));
                    }
                    if close == Some(step) {
                        assert!(Push::new(lane, token).front() == Front::Detached);
                        assert_eq!(lane.depth(token).get(), 1);
                        assert_eq!(arena.inflight().get(), 1);
                        assert!(Push::new(lane, token).complete() == Depth::ZERO);
                        assert_eq!(lane.depth(token).get(), 0);
                        assert_eq!(arena.inflight().get(), 1);
                    }
                }
                let turn = control.begin();
                let released = arena
                    .maintain(turn.turn().app(), token)
                    .expect("retired reply");
                assert_eq!(released.index().get(), lane.index().get());
                assert_eq!(drops.count(), values);
                assert_eq!(failures.count(), usize::from(close.is_none()));
                assert_eq!(arena.inflight().get(), 0);
                assert!(arena.work() == Work::Idle);
            })
            .expect("driver lifecycle");
        reports.assert_stop();
    }
}

#[test]
fn failure_uses_budget() {
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));
    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |core, _: &mut (), seed| {
            let (_, driver, control) = core.split();
            let (token, issue) = driver.context().regions_mut();
            let arena = Setup::try_arena::<Counted>(issue, seed, [1, 4], [[4, 1, 4]; 2])
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let replies =
                [(); 3].map(|()| Counted::try_receiver(lane, token, issue).expect("reply"));
            let cause = Cause::new(17, &drops);
            for expected in [2, 1, 0] {
                let turn = control.begin();
                let measure = Tracker::begin();
                let work = turn.turn().app();
                let quota = work.share::<{ schedule::LIMIT }>();
                let progress = lane.fail(work, token, &cause);
                if expected == 0 {
                    assert_eq!(work.remaining(), 0);
                    assert!(lane.fail(work, token, &cause) == progress);
                }
                drop(quota);
                assert_eq!(measure.finish().allocations, 0);
                if expected == 0 {
                    assert!(progress == Progress::Complete(Depth::ZERO));
                } else {
                    assert!(
                        matches!(progress, Progress::Pending(depth) if depth.get() == expected)
                    );
                }
                assert_eq!(drops.count(), 0);
            }
            let turn = control.begin();
            assert!(lane.fail(turn.turn().app(), token, &cause) == Progress::Complete(Depth::ZERO));
            for reply in replies {
                reply.retire();
            }
        })
        .expect("driver lifecycle");
    reports.assert_stop();
    assert_eq!(drops.count(), 3);
}
