use dope::core::driver::settings::Config;
use dope::core::executor::{Build as _, drive};
use dope::manifold::timing::Throughput;
use dope_fiber::reply::{self, Progress, Work, usage};
use dope_test::{alloc, alloc::Tracker, harness::scenario, reclaim::Events};
use std::{array, mem::MaybeUninit, task::Poll};

pub mod common;

use dope_core::{dope_sys::io::reactor::event::Reclaimed, executor::session::Session};
use dope_fiber::reply::{
    order::{Depth, Front},
    recv,
};
use o3::{base::cell::region, mem::slot};

use crate::common::storage::replies::{
    retire::*,
    support::{self, Counted, Drops, Maintenance},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn retry_after_cancel() {
    let drops = Drops::new();
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("reply lane");
                let source = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                assert!(
                    reply::raw::Push::new(lane, session.driver().region_token())
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
                reply::raw::Push::new(lane, session.driver().region_token()).complete();
                let mut place = MaybeUninit::uninit();
                let Poll::Ready(Ok(Some(held))) = source.poll_held::<support::Error>(
                    session.driver().region_token(),
                    None,
                    slot::raw::Vacant::new(&mut place),
                ) else {
                    panic!("retained reply")
                };
                source.retire();

                let blocked = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                let next = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                let error = reply::raw::Push::new(lane, session.driver().region_token())
                    .try_push(Counted::mixed(&drops))
                    .err()
                    .expect("retained byte credit");
                let (value, cause) = match error {
                    usage::InsertError::Backpressure { value, cause } => Some((value, cause)),
                    _ => None,
                }
                .expect("byte backpressure");
                let (resource, required, avail) = cause.into_parts();
                assert_eq!(
                    (resource, required, avail),
                    (usage::Resource::Bytes, 1, 0)
                );
                assert_eq!(drops.count(), 0);

                blocked.retire();
                let mut drain = Maintenance::new(&arena, &drops);
                drain.try_drain(session).expect("retire blocked reply");
                assert!(matches!(
                    reply::raw::Push::new(lane, session.driver().region_token()).try_failure(),
                    Err(Front::Detached)
                ));
                let error = reply::raw::Push::new(lane, session.driver().region_token())
                    .try_push(value)
                    .err()
                    .expect("detached reply");
                assert!(matches!(
                    &error,
                    usage::InsertError::Front {
                        front: Front::Detached,
                        ..
                    }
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
                reply::raw::Push::new(lane, session.driver().region_token()).complete();
                next.retire();
                drop(held);
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    for event in reports.0 {
        assert!(matches!(event, Reclaimed::Shutdown));
    }
    assert_eq!(drops.count(), 2);
}

#[test]
fn keeps_reply_order() {
    region::Token::scope(|mut token| {
        let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
        {
            let arena =
                reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
            let lane = arena
                .try_lane(reply::raw::LaneIndex::ZERO)
                .expect("lane exists");
            let replies = array::from_fn::<_, 2, _>(|index| {
                let reply = reply::raw::Receiver::try_new(
                    lane,
                    &mut token,
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply");
                assert_eq!(lane.depth(&token).get(), index + 1);
                reply
            });

            assert_eq!(lane.depth(&mut token).get(), 2);
            assert_eq!(reply::raw::Push::new(lane, &mut token).complete().get(), 1);
            assert!((reply::raw::Push::new(lane, &mut token).front()) == (Front::Open));
            assert!((reply::raw::Push::new(lane, &mut token).complete()) == (Depth::ZERO));
            assert!((reply::raw::Push::new(lane, &mut token).front()) == (Front::Empty));
            for reply in replies {
                reply.retire();
            }
        };
    });
}

#[test]
fn drops_one_per_step() {
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("lane exists");
                let reply = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                for _ in 0..3 {
                    assert!(
                        reply::raw::Push::new(lane, session.driver().region_token())
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                assert!(
                    reply::raw::Push::new(lane, session.driver().region_token())
                        .try_fail(Counted::mixed(&drops))
                        .is_ok()
                );
                reply.retire();

                assert_eq!(arena.inflight().get(), 1);
                assert_eq!(drops.count(), 0);
                assert!((arena.work()) == (Work::Pending));
                let mut drain = Maintenance::new(&arena, &drops);
                drain
                    .try_drain(session)
                    .expect("finalize bounded reply maintenance");
                assert!(drain.max_drops <= 1);
                assert_eq!(arena.inflight().get(), 0);
                let released = drain.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                assert!((arena.work()) == (Work::Idle));
                assert_eq!(drops.count(), 4);
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_stop();
}

#[test]
fn complete_during_drain() {
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("lane exists");
                let reply = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                for _ in 0..4 {
                    assert!(
                        reply::raw::Push::new(lane, session.driver().region_token())
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                reply.retire();

                let mut drain = Maintenance::new(&arena, &drops);
                Session::run_for(session, &mut drain, scenario::TIMEOUT, |app| {
                    let (dropped, front, depth) = app.drive(Step {
                        drops: &drops,
                        lane,
                    })?;
                    assert_eq!(dropped, 1);
                    assert!(front == Front::Detached);
                    assert!(depth == Depth::ZERO);
                    Ok::<(), drive::Error>(())
                })
                .expect("finish active reply retirement")
                .expect("observe first retired item");
                assert!(drain.max_drops <= 1);
                assert_eq!(drops.count(), 4);
                assert_eq!(arena.inflight().get(), 0);
                let released = drain.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                assert!((arena.work()) == (Work::Idle));
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_stop();
}

#[test]
fn partial_stays_live() {
    for values in [0, 4] {
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));

        ().run(
            Config::for_profile::<Throughput>(),
            (),
            (),
            &mut reports,
            |(), _, session| {
                let proof = session.driver().region_token().proof();
                let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
                {
                    let arena =
                        reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                            .expect("reply storage")
                            .try_arena::<Counted<'_>, ()>()
                            .expect("reply arena");
                    let lane = arena
                        .try_lane(reply::raw::LaneIndex::ZERO)
                        .expect("lane exists");
                    let reply = reply::raw::Receiver::try_new(
                        lane,
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                    assert_eq!(lane.depth(session.driver().region_token()).get(), 1);
                    for _ in 0..values {
                        assert!(
                            reply::raw::Push::new(lane, session.driver().region_token())
                                .try_push(Counted::data(&drops))
                                .is_ok()
                        );
                    }
                    reply.retire();

                    let mut drain = Maintenance::new(&arena, &drops);
                    drain
                        .try_drain(session)
                        .expect("finalize partial reply retirement");
                    assert!(
                        (reply::raw::Push::new(lane, session.driver().region_token()).front())
                            == (Front::Detached)
                    );
                    assert_eq!(lane.depth(session.driver().region_token()).get(), 1);
                    assert_eq!(drops.count(), values);
                    assert_eq!(arena.inflight().get(), 1);
                    assert!(drain.released.is_empty());

                    reply::raw::Push::new(lane, session.driver().region_token()).complete();
                    assert_eq!(lane.depth(session.driver().region_token()).get(), 0);
                    assert_eq!(arena.inflight().get(), 1);
                    drain
                        .try_drain(session)
                        .expect("finalize detached reply reclaim");
                    assert_eq!(drops.count(), values);
                    assert_eq!(arena.inflight().get(), 0);
                    let released = drain.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([0]));
                    assert!((arena.work()) == (Work::Idle));
                };
            },
            |result| {
                result.expect("driver lifecycle");
            },
        );
        reports.assert_stop();
    }
}

#[test]
fn failure_uses_budget() {
    use dope::core::driver::schedule;

    use crate::common::storage::replies::support::Cause;

    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, core| {
            let (_, driver, control) = core.split();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(
                    layout,
                    driver.context().region_token().proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
                let lane = (lane).expect("required fixture outcome");
                let replies = array::from_fn::<_, 3, _>(|_| {
                    reply::raw::Receiver::try_new(
                        lane,
                        driver.context().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply")
                });
                let cause = Cause::new(17, &drops);
                for expected in [2, 1, 0] {
                    let turn = control.begin();
                    let measure = Tracker::begin();
                    let work = turn.turn().app();
                    let quota = work.share::<{ schedule::LIMIT }>();
                    let progress = lane.fail(work, driver.context().region_token(), &cause);
                    if expected == 0 {
                        assert_eq!(work.remaining(), 0);
                        assert!(
                            lane.fail(work, driver.context().region_token(), &cause) == progress
                        );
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
                    (lane.fail(turn.turn().app(), driver.context().region_token(), &cause))
                        == (Progress::Complete(Depth::ZERO))
                );
                for reply in replies {
                    reply.retire();
                }
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_stop();

    assert_eq!(drops.count(), 3);
}
