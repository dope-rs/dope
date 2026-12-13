use dope::core::driver::{schedule, settings::Config};
use dope_fiber::reply::{
    Progress, Work, layout,
    recv::Accepted,
    store::{Arena, LaneIndex, Pending, Push},
    usage::Bytes,
};
use dope_test::harness::Executor;
use std::task::Poll;

use crate::common::{
    runtime::profile,
    storage::replies::{
        builds::{SCALAR, Scalar},
        support::{Cause, Counted, Drops, Error, Maintenance, Setup, capacity},
    },
};

#[test]
fn retire_lanes_fairly() {
    let drops = Drops::new();
    let failures = Drops::new();
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|scope, (), seed| {
            let (_, context, control) = scope.split();
            let (token, issue) = context.context().regions_mut();
            let arena = Setup::try_arena::<Counted<'_>>(issue, seed, [2, 2], [[10; 3], [8; 3]])
                .expect("arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("batch lane");
            let other = arena.try_lane(LaneIndex::new::<1>()).expect("other lane");
            let source = lane
                .try_register(token, issue, [Accepted::Complete], ((), None))
                .expect("reply registration");
            for _ in 0..8 {
                assert!(
                    Push::new(lane, token)
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
            }
            Push::new(lane, token).complete();
            let Poll::Ready(Ok(batch)) = Pending::from(source).poll_all(token, None) else {
                panic!("completed batch")
            };
            let pending = Counted::try_receiver(other, token, issue).expect("reply registration");
            assert!(
                Push::new(other, token)
                    .try_push(Counted::data(&drops))
                    .is_ok()
            );
            assert!(
                Push::new(other, token)
                    .try_failure()
                    .expect("attached front")
                    .try_fail(Counted::from(&Cause::new(7, &failures)))
                    .is_ok()
            );
            drop(batch);
            pending.retire();
            let mut released = false;
            for _ in 0..10 {
                let before = drops.count() + failures.count();
                if Maintenance::step(control, token, &arena) == Some(other.index().get()) {
                    assert_eq!(failures.count(), 1);
                    assert!(drops.count() < 9);
                    released = true;
                }
                assert_eq!(drops.count() + failures.count(), before + 1);
            }
            assert!(released);
            assert_eq!(arena.inflight().get(), 0);
        })
        .expect("native lifecycle");
}

#[test]
fn retained_order_release() {
    let drops = Drops::new();
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|scope, (), seed| {
            let (_, context, control) = scope.split();
            let (token, issue) = context.context().regions_mut();
            let layout =
                layout::Layout::bounded(capacity(1, 1, 1, SCALAR.len(), 1)).expect("layout");
            let arena = Arena::<Scalar<'_>, Bytes, Counted<'_>, (), false, 1, _>::try_new(
                layout, issue, seed,
            )
            .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            for (failed, settled) in [(false, false), (true, false), (false, true), (true, true)] {
                let source = lane
                    .try_register(token, issue, [Accepted::Payload], ((), None))
                    .expect("reply registration");
                let value = Scalar {
                    bytes: SCALAR,
                    drops: &drops,
                };
                assert!(Push::new(lane, token).try_push(value).is_ok());
                let mut source = Pending::from(source);
                let Poll::Ready(Ok(Some(value))) = source.poll_stream::<Error>(token, None) else {
                    panic!("available row")
                };
                let mut row = Some(value);
                source.retire_group();
                assert!(Maintenance::step(control, token, &arena).is_none());
                assert!(matches!(arena.work(), Work::Idle));
                assert_eq!(arena.inflight().get(), 1);
                if settled {
                    drop(row.take());
                    assert!(Maintenance::step(control, token, &arena).is_none());
                }
                let depth = if failed {
                    let turn = control.begin();
                    let work = turn.turn().app();
                    let _share = work.share::<{ schedule::LIMIT }>();
                    match lane.fail(work, token, &Cause::new(7, &drops)) {
                        Progress::Complete(depth) | Progress::Pending(depth) => depth,
                    }
                } else {
                    Push::new(lane, token).complete()
                };
                assert_eq!(depth.get(), 0);
                drop(row);
                Maintenance::reclaim(control, token, &arena);
            }
        })
        .expect("native lifecycle");
}
