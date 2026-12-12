use dope::core::driver::settings::Config;
use dope::manifold::timing::Throughput;
use dope_fiber::reply::{self, Progress, Work, usage};
use dope_test::harness::Executor;
use dope_test::{alloc, alloc::Tracker, reclaim::Events};
use std::{array, mem::MaybeUninit, task::Poll};

pub mod common;

use dope_fiber::reply::order::{Depth, Front};
use o3::mem::slot;

use crate::common::storage::replies::support::{self, Counted, Drops, Maintenance};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn retry_after_cancel() -> Result<(), String> {
    let drops = Drops::new();
    let mut reports = Events::default();
    Executor((), Config::for_profile::<Throughput>()).try_run(
        &mut reports,
        |session, _: &mut (), _| {
            let (token, issue) = session.driver().regions_mut();
            let proof = token.proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = Counted::try_arena(layout, proof).expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("reply lane");
                let source = Counted::try_receiver(lane, token, issue).expect("reply registration");
                assert!(
                    reply::raw::Push::new(lane, token)
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
                reply::raw::Push::new(lane, token).complete();
                let mut place = MaybeUninit::uninit();
                let Poll::Ready(Ok(Some(held))) =
                    source.poll_held::<support::Error>(token, None, slot::Vacant::new(&mut place))
                else {
                    return Err("expected a retained reply");
                };
                source.retire();

                let blocked =
                    Counted::try_receiver(lane, token, issue).expect("reply registration");
                assert_eq!(lane.depth(token).get(), 1);
                let next = Counted::try_receiver(lane, token, issue).expect("reply registration");
                let Err(usage::InsertError::Backpressure { value, cause }) =
                    reply::raw::Push::new(lane, token).try_push(Counted::mixed(&drops))
                else {
                    return Err("expected byte backpressure");
                };
                let (resource, required, avail) = cause.into_parts();
                assert_eq!((resource, required, avail), (usage::Resource::Bytes, 1, 0));
                assert_eq!(drops.count(), 0);

                blocked.retire();
                let mut drain = Maintenance::new(&arena);
                drain.try_drain(session).expect("retire blocked reply");
                assert!(matches!(
                    reply::raw::Push::new(lane, session.driver().region_token()).try_failure(),
                    Err(Front::Detached)
                ));
                let error =
                    reply::raw::Push::new(lane, session.driver().region_token()).try_push(value);
                assert!(matches!(
                    &error,
                    Err(usage::InsertError::Front {
                        front: Front::Detached,
                        ..
                    })
                ));
                assert_eq!(drops.count(), 0);
                drop(error);
                assert_eq!(drops.count(), 1);
                assert_eq!(lane.depth(session.driver().region_token()).get(), 2);
                assert_eq!(
                    reply::raw::Push::new(lane, session.driver().region_token())
                        .complete()
                        .get(),
                    1
                );
                assert!(matches!(
                    reply::raw::Push::new(lane, session.driver().region_token()).front(),
                    Front::Open
                ));
                let token = session.driver().region_token();
                assert!(reply::raw::Push::new(lane, token).complete() == Depth::ZERO);
                assert!(reply::raw::Push::new(lane, token).front() == Front::Empty);
                next.retire();
                drop(held);
            };
            Ok(())
        },
    )??;
    reports.assert_stops();
    assert_eq!(drops.count(), 2);
    Ok(())
}

#[test]
fn drops_one_per_step() {
    let drops = Drops::new();
    let failures = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, control) = core.split();
            let (token, issue) = driver.context().regions_mut();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            let arena = Counted::try_arena(layout, token.proof()).expect("reply arena");
            let lane = arena
                .try_lane(reply::raw::LaneIndex::ZERO)
                .expect("reply lane");
            let reply = Counted::try_receiver(lane, token, issue).expect("reply registration");
            for _ in 0..3 {
                assert!(
                    reply::raw::Push::new(lane, token)
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
            }
            assert!(
                reply::raw::Push::new(lane, token)
                    .try_fail(Counted::mixed(&failures))
                    .is_ok()
            );
            reply.retire();

            assert_eq!(arena.inflight().get(), 1);
            assert_eq!((drops.count(), failures.count()), (0, 0));
            assert!(arena.work() == Work::Pending);
            for expected in 1..=3 {
                let turn = control.begin();
                assert!(arena.maintain(turn.turn().app(), token).is_none());
                assert_eq!((drops.count(), failures.count()), (expected, 0));
            }
            let turn = control.begin();
            let released = arena
                .maintain(turn.turn().app(), token)
                .expect("retired reply");
            assert_eq!(released.index(), lane.index());
            assert_eq!((drops.count(), failures.count()), (3, 1));
            assert_eq!(arena.inflight().get(), 0);
            assert!(arena.work() == Work::Idle);
        })
        .expect("driver lifecycle");
    reports.assert_stop();
}

#[test]
fn releases_detached_reply() {
    for (values, before) in [(0, 0_usize), (4, 1), (4, 4)] {
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));

        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |core, _: &mut (), _| {
                let (_, driver, control) = core.split();
                let (token, issue) = driver.context().regions_mut();
                let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
                let arena = Counted::try_arena(layout, token.proof()).expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("reply lane");
                let reply = Counted::try_receiver(lane, token, issue).expect("reply registration");
                assert_eq!(lane.depth(token).get(), 1);
                for _ in 0..values {
                    assert!(
                        reply::raw::Push::new(lane, token)
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                reply.retire();

                for step in 1..=before.max(1) {
                    let turn = control.begin();
                    assert!(arena.maintain(turn.turn().app(), token).is_none());
                    assert_eq!(drops.count(), step.min(values));
                }
                assert!(reply::raw::Push::new(lane, token).front() == Front::Detached);
                assert_eq!(lane.depth(token).get(), 1);
                assert_eq!(arena.inflight().get(), 1);
                assert!(reply::raw::Push::new(lane, token).complete() == Depth::ZERO);
                assert_eq!(lane.depth(token).get(), 0);
                assert_eq!(arena.inflight().get(), 1);

                for expected in before + 1..values {
                    let turn = control.begin();
                    assert!(arena.maintain(turn.turn().app(), token).is_none());
                    assert_eq!(drops.count(), expected);
                }
                let turn = control.begin();
                let released = arena
                    .maintain(turn.turn().app(), token)
                    .expect("retired reply");
                assert_eq!(released.index(), lane.index());
                assert_eq!(drops.count(), values);
                assert_eq!(arena.inflight().get(), 0);
                assert!(arena.work() == Work::Idle);
            })
            .expect("driver lifecycle");
        reports.assert_stop();
    }
}

#[test]
fn failure_uses_budget() {
    use dope::core::driver::schedule;

    use crate::common::storage::replies::support::Cause;

    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |core, _: &mut (), _| {
            let (_, driver, control) = core.split();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let (token, issue) = driver.context().regions_mut();
                let arena = Counted::try_arena(layout, token.proof()).expect("reply arena");
                let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
                let lane = (lane).expect("required fixture outcome");
                let replies = array::from_fn::<_, 3, _>(|_| {
                    Counted::try_receiver(lane, token, issue).expect("reply")
                });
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
                        assert!(matches!(progress, Progress::Pending(depth)
                                    if depth.get() == expected));
                    }
                    assert_eq!(drops.count(), 0);
                }
                let turn = control.begin();
                assert!(
                    (lane.fail(turn.turn().app(), token, &cause))
                        == (Progress::Complete(Depth::ZERO))
                );
                for reply in replies {
                    reply.retire();
                }
            };
        })
        .expect("driver lifecycle");
    reports.assert_stop();

    assert_eq!(drops.count(), 3);
}
