use dope::core::driver::{ schedule};
use dope_fiber::reply::{
    LaneIndex, Work, layout, recv,
};

use std::task::Poll;

pub mod common;
use common::{
    runtime::{self, profile},
    schedule::tasks::fixtures::Rounds as _,
    storage::replies::{
        builds::{SCALAR, ScalarBuild},
        support::{Cause, Counted, Drops, Error as ReplyError, capacity, limit},
    },
};

#[test]
fn retire_lanes_fairly() {
    let drops = Drops::new();
    let failures = Drops::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<profile::Tasks>()).with_scope(
        |scope| {
            let (_, mut driver, mut control) = scope.split();
            let layout = layout::Layout::new(capacity(2, 2, 10, 10, 10), limit(8, 8, 8))
                .expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<_>::try_new(layout, driver.region_token().proof())
                    .expect("reply storage").try_arena::<Counted<'_>, ()>().expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("batch lane");
                let other = arena.try_lane(LaneIndex::new::<1>()).expect("other lane");
                let source = lane.register(driver.region_token(), recv::Accepted::Complete, ())
                    .expect("reply registration");
                for _ in 0..8 {
                    assert!(
                        lane.select(driver.region_token())
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                }
                lane.complete(driver.region_token());
                let Poll::Ready(Ok(batch)) = (unsafe { source.poll_all(driver.region_token(), None) }) else { panic!("completed batch") };
                drop(source);
                let pending = other.register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("reply registration");
                assert!(
                    other
                        .select(driver.region_token())
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
                assert!(
                    other
                        .select(driver.region_token())
                        .try_fail(Counted::from(&Cause::new(7, &failures)))
                        .is_ok()
                );
                drop(batch);
                pending.retire();
                let mut released = false;
                for _ in 0..10 {
                    let before = drops.count() + failures.count();
                    let turn = control.begin();
                    turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                        if let Some(lane) = arena.maintain(share.work(), driver.region_token())
                            && lane.index() == LaneIndex::new::<1>()
                        {
                            assert_eq!(failures.count(), 1);
                            assert!(drops.count() < 9);
                            released = true;
                        }
                    });
                    assert_eq!(drops.count() + failures.count(), before + 1);
                    turn.ready_round(|_| {});
                }
                assert!(released);
                assert_eq!(arena.inflight().get(), 0);

            };
        },
        |_| {},
        runtime::check_scope,
    );
}

#[test]
fn retained_order_release() {
    let drops = Drops::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<profile::Tasks>()).with_scope(
        |scope| {
            {
                let (_, context, mut control) = scope.split();
                let mut driver = context;
                let layout =
                    layout::Layout::bounded(capacity(1, 1, 1, SCALAR.len(), 1)).expect("reply layout");
                for (failed, settled) in [(false, false), (true, false), (false, true), (true, true)] {
                    {
                        let arena = dope_fiber::reply::Storage::<_>::try_new(layout, driver.region_token().proof())
                            .expect("reply storage").try_arena::<Counted<'_>, ()>().expect("reply arena");
                        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                        let source = lane.register(driver.region_token(), recv::Accepted::Payload, ())
                    .expect("reply registration");
                        assert!(lane.select(driver.region_token())
                            .try_build(ScalarBuild { bytes: &SCALAR, drops: &drops }).is_ok());
                        let Poll::Ready(Ok(Some(value))) = source.poll_stream::<ReplyError>(driver.region_token(), None) else { panic!("available row") };
                        source.retire();
                        let mut row = Some(value);
                        let turn = control.begin();
                        turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                            assert!(
                                arena
                                    .maintain(share.work(), driver.region_token())
                                    .is_none()
                            );
                        });
                        turn.ready_round(|_| {});
                        assert!(matches!(arena.work(), Work::Idle));
                        assert_eq!(arena.inflight().get(), 1);
                        if settled {
                            drop(row.take());
                            let turn = control.begin();
                            turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                                assert!(
                                    arena
                                        .maintain(share.work(), driver.region_token())
                                        .is_none()
                                );
                            });
                            turn.ready_round(|_| {});
                        }
                        if failed {
                            let turn = control.begin();
                            turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                                let progress = lane.fail(share.work(), driver.region_token(), &Cause::new(7, &drops));
                                assert_eq!(progress.depth().get(), 0);
                            });
                            turn.ready_round(|_| {});
                        } else {
                            assert_eq!(lane.complete(driver.region_token()).get(), 0);
                        }
                        drop(row.take());
                        for _ in 0..3 {
                            if arena.inflight().get() == 0 {
                                break;
                            }
                            let turn = control.begin();
                            turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                                arena.maintain(share.work(), driver.region_token());
                            });
                            turn.ready_round(|_| {});
                        }
                        assert_eq!(arena.inflight().get(), 0);
                        assert!(
                            matches!(arena.work(), Work::Idle),
                            "released entry must not leave a second retirement queued"
                        );
                        drop(row);

                    };
                }
                {
                    let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, driver.region_token().proof())
                        .expect("reply storage").try_arena::<Counted<'_>, ()>().expect("reply arena");
                    let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                    let source = lane.register(driver.region_token(), recv::Accepted::Payload, ()).expect("reply");
                    assert!(lane.select(driver.region_token()).try_push(Counted::from(&Cause::new(7, &drops))).is_ok());
                    lane.complete(driver.region_token());
                    let Poll::Ready(Ok(Some(row))) = source.poll_retained::<ReplyError>(driver.region_token(), None) else { panic!("zero footprint row") };
                    source.retire();
                    let (value, held) = row.into_parts();
                    let (bytes, values) = held.into_parts();
                    assert!(bytes.is_none() && values.is_none());
                    for _ in 0..3 {
                        if arena.inflight().get() == 0 { break; }
                        let turn = control.begin();
                        turn.turn().app().share::<{ schedule::LIMIT }, _>(|share| {
                            arena.maintain(share.work(), driver.region_token());
                        });
                        turn.ready_round(|_| {});
                    }
                    assert_eq!(arena.inflight().get(), 0);
                    assert!(matches!(arena.work(), Work::Idle));
                    assert_eq!(value.failure, Some(7));
                    drop(value);
                }
            };
        },
        |_| {},
        runtime::check_scope,
    );
}
