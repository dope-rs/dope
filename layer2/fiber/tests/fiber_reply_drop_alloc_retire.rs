use dope::core::{driver::life::creation, executor::session::Completion};
use dope_fiber::reply::{Progress, Work, usage};
use dope_test::{alloc, alloc::Tracker, harness::scenario, reclaim::Events};
use std::task::Poll;

use crate::common::runtime;
pub mod common;

use dope_core::io::Reclaimed;
use dope_fiber::reply::{
    LaneIndex,
    order::{Depth, Front},
    recv,
};
use o3::base::cell::region;

use crate::common::storage::replies::{
    retire::*,
    support::{self, Counted, Drops, Error as ReplyError, Maintenance},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn retry_after_cancel() {
    let drops = Drops::new();
    let mut finish = Completion::new();
    let mut reports = Events::default();
    creation::try_run(
        dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>(),
        (),
        (),
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                let source = lane
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                assert!(
                    lane.select(session.driver().region_token())
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
                lane.complete(session.driver().region_token());
                let mut held_place = std::mem::MaybeUninit::uninit();
                let Poll::Ready(Ok(Some(held))) = source.poll_retained::<ReplyError>(
                    session.driver().region_token(),
                    None,
                    o3::mem::slot::raw::Vacant::new(&mut held_place),
                ) else {
                    panic!("retained reply")
                };
                source.retire();

                let blocked = lane
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                let next = lane
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                let error = lane
                    .select(session.driver().region_token())
                    .try_push(Counted::mixed(&drops))
                    .expect_err("retained byte credit");
                let (value, cause) = match error {
                    usage::InsertError::Backpressure { value, cause } => Some((value, cause)),
                    _ => None,
                }
                .expect("byte backpressure");
                let (resource, required, avail) = cause.into_parts();
                assert_eq!(
                    (resource, required.get(), avail.get()),
                    (usage::Resource::Bytes, 1, 0)
                );
                assert_eq!(drops.count(), 0);

                blocked.retire();
                let mut maintenance = Maintenance::new(&arena, &drops);
                maintenance
                    .try_drain(session, &mut finish)
                    .expect("retire blocked reply");
                assert!(matches!(
                    lane.select(session.driver().region_token()).try_failure(),
                    Err(Front::Detached)
                ));
                let error = lane
                    .select(session.driver().region_token())
                    .try_push(value)
                    .expect_err("detached reply");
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
                assert_eq!(lane.complete(session.driver().region_token()).get(), 1);
                assert!(matches!(
                    lane.select(session.driver().region_token()).front(),
                    Front::Open
                ));
                lane.complete(session.driver().region_token());
                next.retire();
                drop(held);
            };
        },
        &mut reports,
        |result| {
            result
                .as_ref()
                .map_err(creation::Error::cause)
                .expect("driver lifecycle");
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
            let arena = dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(
                layout,
                token.proof(),
            )
            .expect("reply storage")
            .try_arena::<Counted<'_>, ()>()
            .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("lane exists");
            let replies = std::array::from_fn::<_, 2, _>(|index| {
                let registered = lane
                    .register(&mut token, [recv::Accepted::Payload], ())
                    .expect("reply");
                assert_eq!(lane.depth(&token).get(), index + 1);
                registered
            });

            assert_eq!(lane.depth(&mut token).get(), 2);
            assert_eq!(lane.complete(&mut token).get(), 1);
            assert!((lane.select(&mut token).front()) == (Front::Open));
            assert!((lane.complete(&mut token)) == (Depth::ZERO));
            assert!((lane.select(&mut token).front()) == (Front::Empty));
            for registration in replies {
                registration.retire();
            }
        };
    });
}

#[test]
fn drops_one_per_step() {
    let mut finish = Completion::new();
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    creation::try_run(
        dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>(),
        (),
        (),
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("lane exists");
                let reply = lane
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                for _ in 0..3 {
                    assert!(
                        lane.select(session.driver().region_token())
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                assert!(
                    lane.select(session.driver().region_token())
                        .try_fail(Counted::mixed(&drops))
                        .is_ok()
                );
                reply.retire();

                assert_eq!(arena.inflight().get(), 1);
                assert_eq!(drops.count(), 0);
                assert!((arena.work()) == (Work::Pending));
                let mut maintenance = Maintenance::new(&arena, &drops);
                maintenance
                    .try_drain(session, &mut finish)
                    .expect("finalize bounded reply maintenance");
                assert!(maintenance.max_drops <= 1);
                assert_eq!(arena.inflight().get(), 0);
                let released = maintenance.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                assert!((arena.work()) == (Work::Idle));
                assert_eq!(drops.count(), 4);
            };
        },
        &mut reports,
        |result| {
            result
                .as_ref()
                .map_err(creation::Error::cause)
                .expect("driver lifecycle");
        },
    );
    runtime::check_reclaimed(&reports.0);
}

#[test]
fn complete_during_drain() {
    let mut finish = Completion::new();
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    creation::try_run(
        dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>(),
        (),
        (),
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("lane exists");
                let reply = lane
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                for _ in 0..4 {
                    assert!(
                        lane.select(session.driver().region_token())
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                reply.retire();

                let mut maintenance = Maintenance::new(&arena, &drops);
                session
                    .with_quiesce(&mut finish, &mut maintenance, scenario::TIMEOUT, |app| {
                        let (dropped, front, depth) = app.drive(Step {
                            drops: &drops,
                            lane,
                        })?;
                        assert_eq!(dropped, 1);
                        assert!(front == Front::Detached);
                        assert!(depth == Depth::ZERO);
                        Ok::<(), dope::core::executor::drive::Error>(())
                    })
                    .expect("finish active reply retirement")
                    .expect("observe first retired item");
                assert!(maintenance.max_drops <= 1);
                assert_eq!(drops.count(), 4);
                assert_eq!(arena.inflight().get(), 0);
                let released = maintenance.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                assert!((arena.work()) == (Work::Idle));
            };
        },
        &mut reports,
        |result| {
            result
                .as_ref()
                .map_err(creation::Error::cause)
                .expect("driver lifecycle");
        },
    );
    runtime::check_reclaimed(&reports.0);
}

#[test]
fn partial_stays_live() {
    for values in [0, 4] {
        let mut finish = Completion::new();
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));

        creation::try_run(
            dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>(
            ),
            (),
            (),
            |(), _, session| {
                let proof = session.driver().region_token().proof();
                let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
                {
                    let arena = dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(
                        layout, proof,
                    )
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                    let lane = arena.try_lane(LaneIndex::ZERO).expect("lane exists");
                    let reply = lane
                        .register(
                            session.driver().region_token(),
                            [recv::Accepted::Payload],
                            (),
                        )
                        .expect("reply registration");
                    assert_eq!(lane.depth(session.driver().region_token()).get(), 1);
                    for _ in 0..values {
                        assert!(
                            lane.select(session.driver().region_token())
                                .try_push(Counted::data(&drops))
                                .is_ok()
                        );
                    }
                    reply.retire();

                    let mut maintenance = Maintenance::new(&arena, &drops);
                    maintenance
                        .try_drain(session, &mut finish)
                        .expect("finalize partial reply retirement");
                    assert!(
                        (lane.select(session.driver().region_token()).front()) == (Front::Detached)
                    );
                    assert_eq!(lane.depth(session.driver().region_token()).get(), 1);
                    assert_eq!(drops.count(), values);
                    assert_eq!(arena.inflight().get(), 1);
                    assert!(maintenance.released.is_empty());

                    lane.complete(session.driver().region_token());
                    assert_eq!(lane.depth(session.driver().region_token()).get(), 0);
                    assert_eq!(arena.inflight().get(), 1);
                    maintenance
                        .try_drain(session, &mut finish)
                        .expect("finalize detached reply reclaim");
                    assert_eq!(drops.count(), values);
                    assert_eq!(arena.inflight().get(), 0);
                    let released = maintenance.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([0]));
                    assert!((arena.work()) == (Work::Idle));
                };
            },
            &mut reports,
            |result| {
                result
                    .as_ref()
                    .map_err(creation::Error::cause)
                    .expect("driver lifecycle");
            },
        );
        runtime::check_reclaimed(&reports.0);
    }
}

#[test]
fn failure_uses_budget() {
    use dope::core::driver::schedule;

    use crate::common::storage::replies::support::Cause;

    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    creation::try_run(
        dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>(),
        (),
        (),
        |(), _, core| {
            let (_, driver, control) = core.split();
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(
                    layout,
                    driver.context().region_token().proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO);
                let lane = (lane).expect("required fixture outcome");
                let replies = std::array::from_fn::<_, 3, _>(|_| {
                    lane.register(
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
                for registration in replies {
                    registration.retire();
                }
            };
        },
        &mut reports,
        |result| {
            result
                .as_ref()
                .map_err(creation::Error::cause)
                .expect("driver lifecycle");
        },
    );
    runtime::check_reclaimed(&reports.0);

    assert_eq!(drops.count(), 3);
}
