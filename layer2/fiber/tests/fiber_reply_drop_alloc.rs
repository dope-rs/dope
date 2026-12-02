use dope::core::executor::session::Completion;
use dope_fiber::reply::{LaneIndex, Work, layout::Layout, recv::attach::Error};
use dope_test::{alloc, reclaim::Events};

use crate::common::runtime;
pub mod common;

use std::{mem, task::Poll};

use dope_fiber::reply::recv;
use dope_test::alloc::Tracker;
use o3::base::cell::region;
use support::{Counted, Drops, Error as ReplyError, Maintenance};

use crate::common::storage::replies::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn drop_allocates_none() {
    let drops = Drops::new();
    let mut measure = None;

    region::Token::scope(|mut token| {
        let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
        {
            let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO);
            let lane = (lane).expect("lane exists");
            {
                let reply = lane
                    .register(&mut token, [recv::Accepted::Payload], ())
                    .expect("reply registration");
                for _ in 0..4 {
                    assert!(
                        lane.select(&mut token)
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                reply.retire();
                assert!((arena.work()) == (Work::Pending));
            }
            measure = Some(Tracker::begin());
        };
    });

    let measure = (measure).expect("allocation measurement must start");
    let allocs = measure.finish().allocations;

    assert_eq!(allocs, 0);
    assert_eq!(drops.count(), 4);
}

#[test]
fn mixed_lanes_release() {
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
            let layout = support::layout(2, 2, [[6; 3], [3; 3]]).expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, proof)
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let left = arena.try_lane(LaneIndex::ZERO).expect("left lane");
                let right = arena.try_lane(LaneIndex::new::<1>()).expect("right lane");
                let left_rx = left
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("left reply");
                let right_rx = right
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("right reply");
                for _ in 0..3 {
                    assert!(
                        left.select(session.driver().region_token())
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                    assert!(
                        right
                            .select(session.driver().region_token())
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                }
                left.complete(session.driver().region_token());
                right.complete(session.driver().region_token());
                let mut maintenance = Maintenance::new(&arena, &drops);
                {
                    let cloned = {
                        let left_set = std::array::from_fn::<_, 3, _>(|_| {
                            let mut value_place = std::mem::MaybeUninit::uninit();
                            let Poll::Ready(Ok(Some(value))) = left_rx.poll_retained::<ReplyError>(
                                session.driver().region_token(),
                                None,
                                o3::mem::slot::raw::Vacant::new(&mut value_place),
                            ) else {
                                panic!("retained left row")
                            };
                            value.into_inner()
                        });
                        let right_set = std::array::from_fn::<_, 3, _>(|_| {
                            let mut value_place = std::mem::MaybeUninit::uninit();
                            let Poll::Ready(Ok(Some(value))) = right_rx
                                .poll_retained::<ReplyError>(
                                    session.driver().region_token(),
                                    None,
                                    o3::mem::slot::raw::Vacant::new(&mut value_place),
                                )
                            else {
                                panic!("retained right row")
                            };
                            value.into_inner()
                        });
                        left_rx.retire();
                        right_rx.retire();
                        let [left_first, left_second, left_third] = left_set;
                        let [right_first, right_second, right_third] = right_set;
                        let left_one = left_first.into_parts();
                        let leftheld = left_one.1.into_parts();
                        let left_buf = leftheld.0.expect("left byte component");
                        let rightone = right_first.into_parts();
                        let rtheld = rightone.1.into_parts();
                        assert!(rtheld.0.is_some());
                        assert!(leftheld.1.is_some());
                        assert!(rtheld.1.is_some());
                        let cloned = left_buf.try_clone();
                        drop((left_second, left_third, right_second, right_third));
                        cloned
                    };
                    assert!(cloned.is_ok(), "clone left bytes");
                    maintenance
                        .try_drain(&mut session, &mut finish)
                        .expect("finish reply maintenance");
                    assert_eq!(
                        arena.inflight().get(),
                        1,
                        "the byte clone keeps only its own lane alive"
                    );
                    let released = maintenance.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([1]));
                }
                maintenance
                    .try_drain(&mut session, &mut finish)
                    .expect("finish reply maintenance");
                assert_eq!(arena.inflight().get(), 0);
                let released = maintenance.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                let next_l = left
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("left reply");
                let next_r = right
                    .register(
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("right reply");
                for _ in 0..3 {
                    assert!(
                        left.select(session.driver().region_token())
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                    assert!(
                        right
                            .select(session.driver().region_token())
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                }
                next_r.retire();
                next_l.retire();
            };
        }),
        &mut reports,
        runtime::check_scope,
    );
    runtime::check_reclaimed(&reports.0);

    assert_eq!(drops.count(), 12);
}

#[test]
fn owner_holds_credits() {
    for forget in [false, true] {
        let mut finish = Completion::new();
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));

        dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>()).run(
            (),
            dope_test::scope::Run::new(|_, mut session| {
                let proof = session.driver().region_token().proof();
                let layout = support::layout(1, if forget { 1 } else { 4 }, [[4, 1, 4]; 2])
                    .expect("reply layout");
                {
                    let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, proof)
                        .expect("reply storage").try_arena::<Counted<'_>, ()>().expect("reply arena");
                    let lane = arena.try_lane(LaneIndex::ZERO);
                    let lane = (lane).expect("lane exists");
                    let response = lane.register(session.driver().region_token(), [recv::Accepted::Payload], ())
                    .expect("reply registration");
                    for index in 0..3 {
                        let value = if forget && index == 0 {
                            Counted::mixed(&drops)
                        } else {
                            Counted::data(&drops)
                        };
                        assert!(
                            lane.select(session.driver().region_token())
                                .try_push(value)
                                .is_ok()
                        );
                    }
                    lane.complete(session.driver().region_token());

                    let mut maintenance = Maintenance::new(&arena, &drops);
                    {
                        let retained = std::array::from_fn::<_, 3, _>(|_| {
                            let mut value_place = std::mem::MaybeUninit::uninit();
                            let Poll::Ready(Ok(Some(value))) = response.poll_retained::<ReplyError>(session.driver().region_token(), None, o3::mem::slot::raw::Vacant::new(&mut value_place)) else { panic!("retained row") };
                            value.into_inner()
                        });
                        response.retire();
                        let [first, middle, last] = retained;
                        let middle = middle.into_parts();
                        assert!(middle.0.is_data());
                        assert_eq!(arena.inflight().get(), 1);
                        maintenance
                            .try_drain(&mut session, &mut finish)
                            .expect("finalize retained entry retirement");
                        assert!((arena.work()) == (Work::Idle));
                        assert!(maintenance.released.is_empty());
                        if forget {
                            let (head, tail, leased) = {
                                let first = first.into_parts();
                                let last = last.into_parts();
                                (first.1, last.1, middle)
                            };
                            mem::forget((head, tail, leased));
                            assert_eq!(drops.count(), 2);
                            assert_eq!(arena.inflight().get(), 1);
                            assert!(matches!(
                                lane.register(session.driver().region_token(), [recv::Accepted::Payload], ()),
                                Err(Error::Full { len, capacity })
                                    if len.get() == 1 && capacity.get() == 1
                            ));
                            return;
                        }
                        drop((first, middle, last));
                    }
                    assert!((arena.work()) == (Work::Pending));
                    assert_eq!(arena.inflight().get(), 1);
                    maintenance
                        .try_drain(&mut session, &mut finish)
                        .expect("finalize retained reply maintenance");
                    assert_eq!(arena.inflight().get(), 0);
                    let released = maintenance.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([0]));
                    assert!((arena.work()) == (Work::Idle));

                };
            }),
            &mut reports,
            runtime::check_scope,
        );
        runtime::check_reclaimed(&reports.0);

        assert_eq!(drops.count(), if forget { 2 } else { 3 });
    }
}

#[test]
fn batch_drops_before_pool() {
    for forget in [false, true] {
        let drops = Drops::new();
        let mut measure = None;

        region::Token::scope(|mut token| {
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<_>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO);
                let lane = (lane).expect("lane exists");
                let response = lane
                    .register(&mut token, [recv::Accepted::Complete], ())
                    .expect("reply registration");
                for _ in 0..4 {
                    assert!(
                        lane.select(&mut token)
                            .try_push(Counted::data(&drops))
                            .is_ok()
                    );
                }
                lane.complete(&mut token);
                let Poll::Ready(Ok(batch)) = (unsafe { response.poll_all(&mut token, None) })
                else {
                    panic!("completed batch")
                };
                drop(response);
                assert_eq!(batch.len().get(), 4);
                measure = Some(Tracker::begin());
                if forget {
                    mem::forget(batch);
                    assert_eq!(arena.inflight().get(), 1);
                    assert_eq!(drops.count(), 0);
                }
            };
        });

        let measure = (measure).expect("allocation measurement must start");
        let allocs = measure.finish().allocations;

        assert_eq!(allocs, 0);
        assert_eq!(drops.count(), 4);
    }
}

#[test]
fn scalar_nodes_return_data() {
    use dope_fiber::reply::{layout::Entries, usage, usage::InsertError};

    use builds::{SCALAR, Scalar};

    let drops = Drops::new();
    let bytes = std::hint::black_box(SCALAR);
    let layout = Layout::single(Entries::new(3), support::limit(1, 96, 2)).expect("reply layout");
    region::Token::scope(|mut token| {
        {
            let arena = dope_fiber::reply::Storage::<_>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let measure = Tracker::begin();
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let [first_rx, second_rx, third_rx] = std::array::from_fn::<_, 3, _>(|_| {
                lane.register(&mut token, [recv::Accepted::Payload], ())
                    .expect("reply registration")
            });
            assert!(
                lane.select(&mut token)
                    .try_push(Scalar {
                        bytes,
                        drops: &drops,
                    })
                    .is_ok()
            );
            let value = match lane.select(&mut token).try_push(Scalar {
                bytes,
                drops: &drops,
            }) {
                Err(InsertError::Backpressure { value, cause }) => {
                    assert_eq!(
                        cause.into_parts(),
                        (
                            usage::Resource::Items,
                            usage::Required::new(1),
                            usage::Available::new(0),
                        )
                    );
                    value
                }
                _ => panic!("queued item"),
            };
            lane.complete(&mut token);
            let Poll::Ready(Ok(Some(first))) = first_rx.poll_first::<ReplyError>(&mut token, None)
            else {
                panic!("scalar node")
            };
            first_rx.retire();
            assert!(lane.select(&mut token).try_push(value).is_ok());
            lane.complete(&mut token);
            let Poll::Ready(Ok(Some(second))) =
                second_rx.poll_first::<ReplyError>(&mut token, None)
            else {
                panic!("scalar node")
            };
            second_rx.retire();
            let mut nodes = [first, second];
            let address = std::ptr::from_ref(nodes[0].get());
            nodes.swap(0, 1);
            assert_eq!(std::ptr::from_ref(nodes[1].get()), address);
            assert_eq!(nodes[1].get().bytes, SCALAR);
            let [second, first] = nodes;

            let value = match lane.select(&mut token).try_push(Scalar {
                bytes,
                drops: &drops,
            }) {
                Err(InsertError::Backpressure { value, cause }) => {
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
                _ => panic!("retained values"),
            };
            drop(first);
            assert_eq!(drops.count(), 1);
            assert!(lane.select(&mut token).try_push(value).is_ok());
            lane.complete(&mut token);
            let Poll::Ready(Ok(Some(third))) = third_rx.poll_first::<ReplyError>(&mut token, None)
            else {
                panic!("scalar node")
            };
            third_rx.retire();
            drop((second, third));
            assert_eq!(drops.count(), 3);
            assert_eq!(measure.finish().allocations, 0);
        };
    });
}
