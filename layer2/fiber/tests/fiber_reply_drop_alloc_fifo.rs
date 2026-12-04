use dope::{
    core::{driver::settings::Config, executor::Build as _},
    manifold::timing::Throughput,
};
use dope_fiber::reply::retain::Reservation;
use dope_fiber::reply::{
    self, recv,
    usage::{Bytes, Usage},
};
use dope_test::alloc::{self, Tracker};
use dope_test::reclaim::Events;
use o3::{base::num::Epoch, mem::slot};
use std::{mem, task::Poll};

pub mod common;

use crate::common::storage::replies::support::{self, Counted, Drops, Maintenance};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn same_reply_wakes() {
    use dope::core::driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule,
    };
    use dope::core::executor::task::context::Context;
    use dope_fiber::reply::{Work, layout, usage};

    use crate::common::{
        runtime::profile,
        storage::replies::{
            builds::{SCALAR, Scalar},
            support::{capacity, limit},
        },
    };

    let drops = Drops::new();
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<profile::Tasks>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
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
                let arena = reply::raw::Storage::<Scalar<'_>, Bytes>::try_new(
                    layout,
                    driver.region_token().proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("reply lane");
                lane.bind_retire(root.target());
                let older = reply::raw::Receiver::try_new(
                    lane,
                    driver.region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("older reply");
                assert!(
                    reply::raw::Push::new(lane, driver.region_token())
                        .try_push(Scalar {
                            bytes: SCALAR,
                            drops: &drops
                        })
                        .is_ok()
                );
                reply::raw::Push::new(lane, driver.region_token()).complete();
                let current = reply::raw::Receiver::try_new(
                    lane,
                    driver.region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("current reply");
                let reserve = Reservation::try_new(
                    lane,
                    usage::Usage::new(usage::Bytes::ZERO, 3),
                )
                .expect("reserve remaining credit");
                let value =
                    match reply::raw::Push::new(lane, driver.region_token()).try_push(Scalar {
                        bytes: SCALAR,
                        drops: &drops,
                    }) {
                        Err(usage::InsertError::Backpressure { value, .. }) => value,
                        _ => panic!("global pressure"),
                    };
                drop(reserve);
                assert!(
                    reply::raw::Push::new(lane, driver.region_token())
                        .try_push(value)
                        .is_ok()
                );
                let failure = match reply::raw::Push::new(lane, driver.region_token())
                    .try_failure()
                    .expect("attached front")
                    .try_fail(Counted::data(&drops))
                {
                    Err((value, usage::Acquire::Backpressure(cause))) => {
                        assert_eq!(
                            cause.into_parts(),
                            (
                                usage::Resource::Values,
                                1,
                                0,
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
                        let mut context =
                            Context::new(root.target(), turn.turn().app(), &mut *driver);
                        let wake = context.completion();
                        response.poll_stream::<support::Error>(context.region_token(), Some(wake))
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
                assert!(
                    reply::raw::Push::new(lane, driver.region_token())
                        .try_fail(failure)
                        .is_ok()
                );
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
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
    assert_eq!(drops.count(), 3);
}

#[test]
fn wakes_each_waiter() {
    use dope::core::driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule,
    };
    use dope_fiber::reply::{Work, layout, usage};

    use crate::common::runtime::profile;

    let drops = Drops::new();
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<profile::Tasks>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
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
                    6,
                ),
                layout::Limit::new(
                    layout::Data::new(1),
                    usage::Bytes::new(400),
                    1,
                ),
            )
            .expect("reply layout");
            {
                let arena = reply::raw::Storage::<Counted<'_>, Usage>::try_new(
                    layout,
                    driver.region_token().proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lanes = [
                    reply::raw::LaneIndex::ZERO,
                    reply::raw::LaneIndex::new::<1>(),
                    reply::raw::LaneIndex::new::<2>(),
                ]
                .map(|index| arena.try_lane(index).expect("reply lane"));
                let source = reply::raw::Receiver::try_new(
                    lanes[0],
                    driver.region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                let value = Counted {
                    failure: None,
                    bytes: 400,
                    drops: &drops,
                };
                assert!(
                    reply::raw::Push::new(lanes[0], driver.region_token())
                        .try_push(value)
                        .is_ok()
                );
                reply::raw::Push::new(lanes[0], driver.region_token()).complete();
                let retained = {
                    let mut place = mem::MaybeUninit::uninit();
                    let Poll::Ready(Ok(Some(value))) = source.poll_held::<support::Error>(
                        driver.region_token(),
                        None,
                        slot::raw::Vacant::new(&mut place),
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
                    reply::raw::Receiver::try_new(
                        lane,
                        driver.region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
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
                            reply::raw::Push::new(lane, driver.region_token()).try_push(value),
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
                            reply::raw::Push::new(lanes[index], driver.region_token())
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
                for reply in replies {
                    reply.retire();
                }
            };
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn cancels_round_frontier() {
    use dope::core::driver::{
        route::{KeyTag, indices::SlotIndex},
        schedule,
    };
    use dope_fiber::reply::{Work, layout};

    use crate::common::{
        runtime::profile,
        storage::replies::support::{capacity, limit},
    };

    let drops = Drops::new();
    let mut reports = Events::default();
    ().run(
        Config::for_profile::<profile::Tasks>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let (_, context, control) = session.split();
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
                let arena = reply::raw::Storage::<Counted<'_>, Usage>::try_new(
                    layout,
                    driver.region_token().proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lanes = [
                    reply::raw::LaneIndex::ZERO,
                    reply::raw::LaneIndex::new::<1>(),
                    reply::raw::LaneIndex::new::<2>(),
                    reply::raw::LaneIndex::new::<3>(),
                ]
                .map(|index| arena.try_lane(index).expect("reply lane"));
                let [first, second, third, fourth] = lanes.map(|lane| {
                    reply::raw::Receiver::try_new(
                        lane,
                        driver.region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration")
                });
                for (lane, root) in lanes[2..].iter().zip(&roots) {
                    lane.bind_retire(root.target());
                }
                for (index, bytes) in [400, 200, 300, 300].into_iter().enumerate() {
                    let result = reply::raw::Push::new(lanes[index], driver.region_token())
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
                reply::raw::Push::new(lanes[1], driver.region_token()).complete();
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
                reply::raw::Push::new(lanes[0], driver.region_token()).complete();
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
        |native| native.expect("native lifecycle"),
    );
    reports.assert_empty();
}

#[test]
fn keeps_release_order() {
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(2, 2, [[2; 3], [1; 3]]).expect("reply layout");
            {
                let arena = reply::raw::Storage::<Counted<'_>, Usage>::try_new(layout, proof)
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let left = (arena.try_lane(reply::raw::LaneIndex::ZERO)).expect("left lane exists");
                let right =
                    (arena.try_lane(reply::raw::LaneIndex::new::<1>())).expect("right lane exists");
                let [left_rx, right_rx] = [left, right].map(|lane| {
                    let driver = session.driver();
                    let region = driver.region_token();
                    let reply = reply::raw::Receiver::try_new(
                        lane,
                        region,
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                    assert!(
                        reply::raw::Push::new(lane, region)
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                    reply::raw::Push::new(lane, region).complete();
                    reply
                });
                let mut drain = Maintenance::new(&arena, &drops);
                let measure = {
                    let credit;
                    let measure = {
                        let mut lslot = mem::MaybeUninit::uninit();
                        let Poll::Ready(Ok(Some(left))) = left_rx.poll_held::<support::Error>(
                            session.driver().region_token(),
                            None,
                            slot::raw::Vacant::new(&mut lslot),
                        ) else {
                            panic!("left reply retention")
                        };
                        let mut rslot = mem::MaybeUninit::uninit();
                        let Poll::Ready(Ok(Some(right))) = right_rx.poll_held::<support::Error>(
                            session.driver().region_token(),
                            None,
                            slot::raw::Vacant::new(&mut rslot),
                        ) else {
                            panic!("right reply retention")
                        };
                        left_rx.retire();
                        right_rx.retire();
                        drain
                            .try_drain(session)
                            .expect("retire while owners remain live");
                        assert_eq!(arena.inflight().get(), 2);
                        assert!(drain.released.is_empty());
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
                    drain
                        .try_drain(session)
                        .expect("release the right lane first");
                    let released = drain.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([1]));
                    assert_eq!(
                        arena.inflight().get(),
                        1,
                        "the left value credit still retains its entry"
                    );

                    Tracker::begin()
                };
                assert_eq!(measure.finish().allocations, 0);

                drain.try_drain(session).expect("drain deferred releases");
                let released = drain.released.drain(..);
                assert!(
                    released.map(|lane| lane.index().get()).eq([0]),
                    "partial owners must not duplicate a queued release"
                );
                assert_eq!(arena.inflight().get(), 0);
            };
        },
        |native| native.expect("native lifecycle"),
    );
    reports.assert_stop();

    assert_eq!(drops.count(), 2);
}
