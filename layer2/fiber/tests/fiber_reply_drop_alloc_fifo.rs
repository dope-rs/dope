use dope::core::executor::session::Completion;
use dope_fiber::reply::{LaneIndex, recv};
use dope_test::alloc::{self, Tracker};
use dope_test::reclaim::Events;
use std::task::Poll;

use crate::common::runtime;
pub mod common;

use crate::common::storage::replies::support::{
    self, Counted, Drops, Error as ReplyError, Maintenance,
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn wakes_after_same_reply_consumption() {
    use dope::core::driver::{
        route::{Epoch, KeyTag, indices::SlotIndex},
        schedule,
    };
    use dope_fiber::{
        context::Context,
        reply::{Work, layout, usage},
    };

    use crate::common::{
        runtime::profile,
        storage::replies::{
            builds::{SCALAR, ScalarBuild},
            support::{capacity, limit},
        },
    };

    let drops = Drops::new();
    let mut reports = Events::default();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        profile::Tasks,
    >())
    .with_scope(
        |scope| {
            let (_, context, mut control) = scope.split();
            let core = context.driver_ref();
            let route = core
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::from(0), Epoch::INITIAL)
                .dispatch();
            let root = core.ready().make_slot(route).expect("ready slot");
            let driver = context.context();
            let layout = layout::Layout::new(
                capacity(1, 2, 4, 4 * SCALAR.len(), 4),
                limit(1, SCALAR.len(), 1),
            )
            .expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<_>::try_new(layout, driver.region_token().proof())
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                lane.bind_retire(root.target());
                let older = lane
                    .register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("older reply");
                assert!(
                    lane.select(driver.region_token())
                        .try_build(ScalarBuild {
                            bytes: &SCALAR,
                            drops: &drops
                        })
                        .is_ok()
                );
                lane.complete(driver.region_token());
                let current = lane
                    .register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("current reply");
                let reserve = lane
                    .try_reserve(usage::Usage::new(usage::Bytes::ZERO, usage::Values::new(3)))
                    .expect("reserve remaining credit");
                let builder = match lane.select(driver.region_token()).try_build(ScalarBuild {
                    bytes: &SCALAR,
                    drops: &drops,
                }) {
                    Err(usage::PushError::Backpressure { builder, .. }) => builder,
                    _ => panic!("global pressure"),
                };
                drop(reserve);
                assert!(
                    lane.select(driver.region_token())
                        .try_build(builder)
                        .is_ok()
                );
                let failure = match lane
                    .select(driver.region_token())
                    .try_failure()
                    .expect("attached front")
                    .try_fail(Counted::data(&drops))
                {
                    Err((value, usage::Acquire::Backpressure(cause))) => {
                        assert_eq!(
                            cause.into_parts(),
                            (
                                usage::Resource::Values,
                                usage::Required::new(1),
                                usage::Available::new(0),
                            )
                        );
                        value
                    }
                    _ => panic!("local pressure"),
                };
                assert_eq!(drops.count(), 0);
                let _ = root.take();
                let turn = control.begin();
                {
                    let work = turn.turn().app();
                    let _share = work.share::<{ schedule::LIMIT }>();
                    arena.maintain(work, driver.region_token());
                }
                assert!(
                    matches!(root.take(), schedule::ready::Readiness::Idle),
                    "stale global link cannot wake a local wait"
                );
                assert!(matches!(arena.work(), Work::Idle));

                let mut held = [None, None];
                for (index, response) in [&older, &current].into_iter().enumerate() {
                    let turn = control.begin();
                    let result = {
                        let mut context = ::core::pin::pin!(Context::new(
                            root.target(),
                            turn.turn().app(),
                            &mut *driver,
                        ));
                        let wake = context.as_ref().completion();
                        response
                            .poll_stream::<ReplyError>(context.as_mut().region_token(), Some(wake))
                    };
                    held[index] = Some(match result {
                        Poll::Ready(Ok(Some(value))) => value,
                        _ => panic!("queued value"),
                    });
                    assert_eq!(
                        usize::from(matches!(root.take(), schedule::ready::Readiness::Ready)),
                        index
                    );
                }
                assert!(lane.select(driver.region_token()).try_fail(failure).is_ok());
                assert_eq!(lane.depth(driver.region_token()).get(), 0);
                assert_eq!(drops.count(), 0);
                assert!(
                    held.iter()
                        .all(|value| value.as_ref().expect("retained value").get().bytes == SCALAR)
                );
                current.retire();
                older.retire();
            };
        },
        &mut reports,
        runtime::check_scope,
    );
    runtime::check_reports(&reports.0);
    assert_eq!(drops.count(), 3);
}

#[test]
fn wakes_each_waiter() {
    use dope::core::driver::{
        route::{Epoch, KeyTag, indices::SlotIndex},
        schedule,
    };
    use dope_fiber::reply::{Work, layout, usage};

    use crate::common::runtime::profile;

    let drops = Drops::new();
    let mut reports = Events::default();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        profile::Tasks,
    >())
    .with_scope(
        |scope| {
            let (_, context, mut control) = scope.split();
            let core = context.driver_ref();
            let routes = [0, 1, 2].map(|index| {
                core.targets::<KeyTag<0>>()
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch()
            });
            let roots = routes.map(|route| core.ready().make_slot(route).expect("ready slot"));
            let driver = context.context();
            let layout = layout::Layout::new(
                layout::Capacity::new(
                    layout::Lanes::new(3),
                    layout::Entries::new(3),
                    layout::Data::new(6),
                    usage::Bytes::new(600),
                    usage::Values::new(6),
                ),
                layout::Limit::new(
                    layout::Data::new(1),
                    usage::Bytes::new(400),
                    usage::Values::new(1),
                ),
            )
            .expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<_>::try_new(layout, driver.region_token().proof())
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lanes = [
                    LaneIndex::ZERO,
                    LaneIndex::new::<1>(),
                    LaneIndex::new::<2>(),
                ]
                .map(|index| arena.try_lane(index).expect("reply lane"));
                let source = lanes[0]
                    .register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("reply registration");
                let value = Counted {
                    failure: None,
                    bytes: 400,
                    drops: &drops,
                };
                assert!(
                    lanes[0]
                        .select(driver.region_token())
                        .try_push(value)
                        .is_ok()
                );
                lanes[0].complete(driver.region_token());
                let retained = {
                    let mut value_place = std::mem::MaybeUninit::uninit();
                    let Poll::Ready(Ok(Some(value))) = source.poll_retained::<ReplyError>(
                        driver.region_token(),
                        None,
                        o3::mem::slot::Vacant::new(&mut value_place),
                    ) else {
                        panic!("retained reply")
                    };
                    source.retire();
                    for root in &roots {
                        let _ = root.take();
                    }
                    value.into_inner()
                };
                let held = {
                    let retained = retained.into_parts();
                    retained.1
                };
                let replies = [lanes[1], lanes[2]].map(|lane| {
                    lane.register(driver.region_token(), recv::Accepted::Payload, ())
                        .expect("waiter")
                });
                let values;
                let measure = {
                    let (bytes, retained) = held.into_parts();
                    values = retained;
                    assert!(bytes.is_some(), "retained reply owns byte credit");
                    for index in 0..2 {
                        let lane = lanes[index + 1];
                        lane.bind_retire(roots[index + 1].target());
                        let value = Counted {
                            failure: None,
                            bytes: 200,
                            drops: &drops,
                        };
                        assert!(matches!(
                            lane.select(driver.region_token()).try_push(value),
                            Err(usage::InsertError::Backpressure { .. })
                        ));
                    }
                    for root in &roots {
                        let _ = root.take();
                    }
                    Tracker::begin()
                };
                let allocs = measure.finish();
                assert_eq!((allocs.allocations, allocs.allocated_bytes), (0, 0));
                assert!(values.is_some(), "retained reply keeps its value credit");
                assert!(matches!(arena.work(), Work::Pending));
                for root in &roots {
                    assert!(matches!(root.take(), schedule::ready::Readiness::Idle));
                }
                let mut done = [false; 2];
                for _ in 0..3 {
                    let turn = control.begin();
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        assert_eq!(work.remaining(), 1);
                        for _ in 0..3 {
                            arena.maintain(work, driver.region_token());
                        }
                        assert_eq!(work.remaining(), 0);
                    }
                    for (index, root) in roots.iter().enumerate() {
                        if !matches!(root.take(), schedule::ready::Readiness::Ready) {
                            continue;
                        }
                        assert!(index > 0 && !done[index - 1]);
                        let value = Counted {
                            failure: None,
                            bytes: 200,
                            drops: &drops,
                        };
                        assert!(
                            lanes[index]
                                .select(driver.region_token())
                                .try_push(value)
                                .is_ok()
                        );
                        done[index - 1] = true;
                    }
                    if done == [true; 2] {
                        break;
                    }
                }
                assert_eq!(done, [true; 2]);
                for registration in replies {
                    registration.retire();
                }
            };
        },
        &mut reports,
        runtime::check_scope,
    );
    runtime::check_reports(&reports.0);
}

#[test]
fn cancels_round_frontier() {
    use dope::core::driver::{
        route::{Epoch, KeyTag, indices::SlotIndex},
        schedule,
    };
    use dope_fiber::reply::{Work, layout};

    use crate::common::{
        runtime::profile,
        storage::replies::support::{capacity, limit},
    };

    let drops = Drops::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        profile::Tasks,
    >())
    .with_scope(
        |scope| {
            let (_, context, mut control) = scope.split();
            let core = context.driver_ref();
            let routes = [2, 3].map(|index| {
                core.targets::<KeyTag<0>>()
                    .bind(SlotIndex::from(index), Epoch::INITIAL)
                    .dispatch()
            });
            let roots = routes.map(|route| core.ready().make_slot(route).expect("ready slot"));
            let driver = context.context();
            let layout = layout::Layout::new(capacity(4, 4, 8, 800, 8), limit(1, 500, 1))
                .expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<_>::try_new(layout, driver.region_token().proof())
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lanes = [
                    LaneIndex::ZERO,
                    LaneIndex::new::<1>(),
                    LaneIndex::new::<2>(),
                    LaneIndex::new::<3>(),
                ]
                .map(|index| arena.try_lane(index).expect("reply lane"));
                let [first, second, third, fourth] = lanes.map(|lane| {
                    lane.register(driver.region_token(), recv::Accepted::Payload, ())
                        .expect("reply registration")
                });
                for (lane, root) in lanes[2..].iter().zip(&roots) {
                    lane.bind_retire(root.target());
                }
                for (index, bytes) in [400, 200, 300, 300].into_iter().enumerate() {
                    let result = lanes[index]
                        .select(driver.region_token())
                        .try_push(Counted {
                            failure: None,
                            bytes,
                            drops: &drops,
                        });
                    assert_eq!(result.is_ok(), index < 2);
                }
                for root in &roots {
                    let _ = root.take();
                }

                second.retire();
                lanes[1].complete(driver.region_token());
                for _ in 0..2 {
                    let turn = control.begin();
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        arena.maintain(work, driver.region_token());
                    }
                    for root in &roots {
                        assert!(matches!(root.take(), schedule::ready::Readiness::Idle));
                    }
                }
                lanes[3].deactivate(driver.region_token());
                for _ in 0..8 {
                    let turn = control.begin();
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        arena.maintain(work, driver.region_token());
                    }
                    for root in &roots {
                        assert!(matches!(root.take(), schedule::ready::Readiness::Idle));
                    }
                }
                assert!(matches!(arena.work(), Work::Idle));

                first.retire();
                lanes[0].complete(driver.region_token());
                let mut woken = [0; 2];
                for _ in 0..8 {
                    let turn = control.begin();
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        arena.maintain(work, driver.region_token());
                    }
                    for (root, count) in roots.iter().zip(&mut woken) {
                        if matches!(root.take(), schedule::ready::Readiness::Ready) {
                            *count += 1;
                        }
                    }
                }
                assert_eq!(woken, [1, 0]);
                assert!(matches!(arena.work(), Work::Idle));
                third.retire();
                fourth.retire();
            };
        },
        &mut (),
        runtime::check_scope,
    );
}

#[test]
fn keeps_release_order() {
    let mut finish = Completion::new();
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<
        dope::manifold::timing::Throughput,
    >())
    .run(
        (),
        dope_test::scope::Run::new(|_, mut session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(2, 2, [[2; 3], [1; 3]]).expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, proof)
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let left = (arena.try_lane(LaneIndex::ZERO)).expect("left lane exists");
                let right = (arena.try_lane(LaneIndex::new::<1>())).expect("right lane exists");
                let [left_rx, right_rx] = [left, right].map(|lane| {
                    let driver = session.driver();
                    let region = driver.region_token();
                    let registration = lane
                        .register(region, recv::Accepted::Payload, ())
                        .expect("reply registration");
                    assert!(lane.select(region).try_push(Counted::data(&drops)).is_ok());
                    lane.complete(region);
                    registration
                });
                let mut maintenance = Maintenance::new(&arena, &drops);
                let measure = {
                    let credit;
                    let measure = {
                        let mut left_place = std::mem::MaybeUninit::uninit();
                        let Poll::Ready(Ok(Some(left))) = left_rx.poll_retained::<ReplyError>(
                            session.driver().region_token(),
                            None,
                            o3::mem::slot::Vacant::new(&mut left_place),
                        ) else {
                            panic!("left reply retention")
                        };
                        let mut right_place = std::mem::MaybeUninit::uninit();
                        let Poll::Ready(Ok(Some(right))) = right_rx.poll_retained::<ReplyError>(
                            session.driver().region_token(),
                            None,
                            o3::mem::slot::Vacant::new(&mut right_place),
                        ) else {
                            panic!("right reply retention")
                        };
                        left_rx.retire();
                        right_rx.retire();
                        maintenance
                            .try_drain(&mut session, &mut finish)
                            .expect("retire while owners remain live");
                        assert_eq!(arena.inflight().get(), 2);
                        assert!(maintenance.released.is_empty());
                        let left = left.into_inner().into_parts();
                        let (bytes, values) = left.1.into_parts();
                        assert!(bytes.is_none());
                        credit = values;
                        let measure = Tracker::begin();
                        drop(right);
                        measure
                    };
                    assert_eq!(measure.finish().allocations, 0);
                    assert!(credit.is_some(), "the left payload owns value credit");
                    maintenance
                        .try_drain(&mut session, &mut finish)
                        .expect("release the right lane first");
                    let released = maintenance.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([1]));
                    assert_eq!(
                        arena.inflight().get(),
                        1,
                        "the left value credit still retains its entry"
                    );

                    Tracker::begin()
                };
                assert_eq!(measure.finish().allocations, 0);

                maintenance
                    .try_drain(&mut session, &mut finish)
                    .expect("drain deferred releases");
                let released = maintenance.released.drain(..);
                assert!(
                    released.map(|lane| lane.index().get()).eq([0]),
                    "partial owners must not duplicate a queued release"
                );
                assert_eq!(arena.inflight().get(), 0);
            };
        }),
        &mut reports,
        runtime::check_scope,
    );
    runtime::check_reclaimed(&reports.0);

    assert_eq!(drops.count(), 2);
}
