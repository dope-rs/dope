use dope::{core::driver::settings::Config, manifold::timing::Throughput};
use dope_fiber::reply::{
    self, Work, layout::Layout, raw::Receiver, recv::attach::Error, usage::Bytes,
};
use dope_test::harness::Executor;
use dope_test::{alloc, reclaim::Events};

pub mod common;

use std::{array, hint, mem, ptr, task::Poll};

use dope_fiber::reply::recv;
use dope_test::alloc::Tracker;
use o3::{
    base::cell::{brand, region},
    mem::slot::Vacant,
};
use support::{Counted, Drops, Maintenance};

use crate::common::storage::replies::*;

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn drop_allocates_none() {
    let drops = Drops::new();
    let mut measure = None;

    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
        {
            let arena = Counted::try_arena(layout, token.proof()).expect("reply arena");
            let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
            let lane = (lane).expect("lane exists");
            {
                let reply = Counted::try_receiver(lane, &mut token, &mut issue)
                    .expect("reply registration");
                for _ in 0..4 {
                    assert!(
                        reply::raw::Push::new(lane, &mut token)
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
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    Executor((), Config::for_profile::<Throughput>())
        .try_run(&mut reports, |session, _: &mut (), _| {
            let (token, issue) = session.driver().regions_mut();
            let proof = token.proof();
            let layout = support::layout(2, 2, [[6; 3], [3; 3]]).expect("reply layout");
            {
                let arena = Counted::try_arena(layout, proof).expect("reply arena");
                let left = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("left lane");
                let right = arena
                    .try_lane(reply::raw::LaneIndex::new::<1>())
                    .expect("right lane");
                let left_rx = Counted::try_receiver(left, token, issue).expect("left reply");
                let right_rx = Counted::try_receiver(right, token, issue).expect("right reply");
                for _ in 0..3 {
                    assert!(
                        reply::raw::Push::new(left, token)
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                    assert!(
                        reply::raw::Push::new(right, token)
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                }
                reply::raw::Push::new(left, token).complete();
                reply::raw::Push::new(right, token).complete();
                let mut drain = Maintenance::new(&arena);
                {
                    let cloned = {
                        let left_set = array::from_fn::<_, 3, _>(|_| {
                            let mut place = mem::MaybeUninit::uninit();
                            let Poll::Ready(Ok(Some(value))) = left_rx.poll_held::<support::Error>(
                                token,
                                None,
                                Vacant::new(&mut place),
                            ) else {
                                panic!("retained left row")
                            };
                            value.into_inner()
                        });
                        let right = array::from_fn::<_, 3, _>(|_| {
                            let mut place = mem::MaybeUninit::uninit();
                            let Poll::Ready(Ok(Some(value))) = right_rx
                                .poll_held::<support::Error>(token, None, Vacant::new(&mut place))
                            else {
                                panic!("retained right row")
                            };
                            value.into_inner()
                        });
                        left_rx.retire();
                        right_rx.retire();
                        let [left_a, left_b, left_c] = left_set;
                        let [right_a, right_b, right_c] = right;
                        let left_one = left_a.into_parts();
                        let leftheld = left_one.1.into_parts();
                        let left_buf = leftheld.0.expect("left byte component");
                        let rightone = right_a.into_parts();
                        let rtheld = rightone.1.into_parts();
                        assert!(rtheld.0.is_some());
                        assert!(leftheld.1.is_some());
                        assert!(rtheld.1.is_some());
                        let cloned = left_buf.try_clone();
                        drop((left_b, left_c, right_b, right_c));
                        cloned
                    };
                    assert!(cloned.is_ok(), "clone left bytes");
                    drain.try_drain(session).expect("finish reply maintenance");
                    assert_eq!(
                        arena.inflight().get(),
                        1,
                        "the byte clone keeps only its own lane alive"
                    );
                    let released = drain.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([1]));
                }
                drain.try_drain(session).expect("finish reply maintenance");
                assert_eq!(arena.inflight().get(), 0);
                let released = drain.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                let (token, issue) = session.driver().regions_mut();
                let next_l = Counted::try_receiver(left, token, issue).expect("left reply");
                let next_r = Counted::try_receiver(right, token, issue).expect("right reply");
                for _ in 0..3 {
                    assert!(
                        reply::raw::Push::new(left, token)
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                    assert!(
                        reply::raw::Push::new(right, token)
                            .try_push(Counted::mixed(&drops))
                            .is_ok()
                    );
                }
                next_r.retire();
                next_l.retire();
            };
        })
        .expect("native lifecycle");
    reports.assert_stop();

    assert_eq!(drops.count(), 12);
}

#[test]
fn owner_holds_credits() {
    for forget in [false, true] {
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));

        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |session, _: &mut (), _| {
                let (token, issue) = session.driver().regions_mut();
                let proof = token.proof();
                let layout = support::layout(1, if forget { 1 } else { 4 }, [[4, 1, 4]; 2])
                    .expect("reply layout");
                {
                    let arena = Counted::try_arena(layout, proof).expect("reply arena");
                    let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
                    let lane = (lane).expect("lane exists");
                    let response =
                        Counted::try_receiver(lane, token, issue).expect("reply registration");
                    for index in 0..3 {
                        let value = if forget && index == 0 {
                            Counted::mixed(&drops)
                        } else {
                            Counted::data(&drops)
                        };
                        assert!(reply::raw::Push::new(lane, token).try_push(value).is_ok());
                    }
                    reply::raw::Push::new(lane, token).complete();

                    let mut drain = Maintenance::new(&arena);
                    {
                        let retained = array::from_fn::<_, 3, _>(|_| {
                            let mut place = mem::MaybeUninit::uninit();
                            let Poll::Ready(Ok(Some(value))) = response
                                .poll_held::<support::Error>(token, None, Vacant::new(&mut place))
                            else {
                                panic!("retained row")
                            };
                            value.into_inner()
                        });
                        response.retire();
                        let [first, middle, last] = retained;
                        let middle = middle.into_parts();
                        assert!(middle.0.is_data());
                        assert_eq!(arena.inflight().get(), 1);
                        drain
                            .try_drain(session)
                            .expect("finalize retained entry retirement");
                        assert!((arena.work()) == (Work::Idle));
                        assert!(drain.released.is_empty());
                        if forget {
                            let (head, tail, leased) = {
                                let first = first.into_parts();
                                let last = last.into_parts();
                                (first.1, last.1, middle)
                            };
                            mem::forget((head, tail, leased));
                            assert_eq!(drops.count(), 2);
                            let (token, issue) = session.driver().regions_mut();
                            assert_eq!(arena.inflight().get(), 1);
                            assert!(matches!(
                                Counted::try_receiver(lane, token, issue),
                                Err(Error::Full { len, capacity })
                                    if len.get() == 1 && capacity.get() == 1
                            ));
                            return;
                        }
                        drop((first, middle, last));
                    }
                    assert!((arena.work()) == (Work::Pending));
                    assert_eq!(arena.inflight().get(), 1);
                    drain
                        .try_drain(session)
                        .expect("finalize retained reply maintenance");
                    assert_eq!(arena.inflight().get(), 0);
                    let released = drain.released.drain(..);
                    assert!(released.map(|lane| lane.index().get()).eq([0]));
                    assert!((arena.work()) == (Work::Idle));
                };
            })
            .expect("native lifecycle");
        reports.assert_stop();

        assert_eq!(drops.count(), if forget { 2 } else { 3 });
    }
}

#[test]
fn batch_drops_before_pool() {
    for forget in [false, true] {
        let drops = Drops::new();
        let mut measure = None;

        region::Seed::scope(&mut (), |seed, ()| {
            let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = Counted::try_arena(layout, token.proof()).expect("reply arena");
                let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
                let lane = (lane).expect("lane exists");
                let batch = {
                    let response = Receiver::try_new(
                        lane,
                        &mut token,
                        &mut issue,
                        [recv::Accepted::Complete],
                        (),
                    )
                    .expect("reply registration");
                    for _ in 0..4 {
                        assert!(
                            reply::raw::Push::new(lane, &mut token)
                                .try_push(Counted::data(&drops))
                                .is_ok()
                        );
                    }
                    reply::raw::Push::new(lane, &mut token).complete();
                    match unsafe { response.poll_all(&mut token, None) } {
                        Poll::Ready(Ok(batch)) => batch,
                        _ => panic!("completed batch"),
                    }
                };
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
    use dope_fiber::reply::{usage, usage::InsertError};

    use builds::{SCALAR, Scalar};

    let drops = Drops::new();
    let bytes = hint::black_box(SCALAR);
    let layout = Layout::new(support::capacity(1, 3, 1, 96, 2), support::limit(1, 96, 2))
        .expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        {
            let arena = reply::raw::Storage::<Scalar<'_>, Bytes>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let measure = Tracker::begin();
            let lane = arena
                .try_lane(reply::raw::LaneIndex::ZERO)
                .expect("reply lane");
            let [first_rx, next_rx, third_rx] = array::from_fn::<_, 3, _>(|_| {
                Receiver::try_new(lane, &mut token, &mut issue, [recv::Accepted::Payload], ())
                    .expect("reply registration")
            });
            assert!(
                reply::raw::Push::new(lane, &mut token)
                    .try_push(Scalar {
                        bytes,
                        drops: &drops,
                    })
                    .is_ok()
            );
            let value = match reply::raw::Push::new(lane, &mut token).try_push(Scalar {
                bytes,
                drops: &drops,
            }) {
                Err(InsertError::Backpressure { value, cause }) => {
                    assert_eq!(cause.into_parts(), (usage::Resource::Items, 1, 0,));
                    value
                }
                _ => panic!("queued item"),
            };
            reply::raw::Push::new(lane, &mut token).complete();
            let Poll::Ready(Ok(Some(first))) =
                first_rx.poll_first::<support::Error>(&mut token, None)
            else {
                panic!("scalar node")
            };
            first_rx.retire();
            assert!(
                reply::raw::Push::new(lane, &mut token)
                    .try_push(value)
                    .is_ok()
            );
            reply::raw::Push::new(lane, &mut token).complete();
            let Poll::Ready(Ok(Some(second))) =
                next_rx.poll_first::<support::Error>(&mut token, None)
            else {
                panic!("scalar node")
            };
            next_rx.retire();
            let mut nodes = [first, second];
            let address = ptr::from_ref(nodes[0].get());
            nodes.swap(0, 1);
            assert_eq!(ptr::from_ref(nodes[1].get()), address);
            assert_eq!(nodes[1].get().bytes, SCALAR);
            let [second, first] = nodes;

            let value = match reply::raw::Push::new(lane, &mut token).try_push(Scalar {
                bytes,
                drops: &drops,
            }) {
                Err(InsertError::Backpressure { value, cause }) => {
                    assert_eq!(cause.into_parts(), (usage::Resource::Values, 1, 0,));
                    value
                }
                _ => panic!("retained values"),
            };
            drop(first);
            assert_eq!(drops.count(), 1);
            assert!(
                reply::raw::Push::new(lane, &mut token)
                    .try_push(value)
                    .is_ok()
            );
            reply::raw::Push::new(lane, &mut token).complete();
            let Poll::Ready(Ok(Some(third))) =
                third_rx.poll_first::<support::Error>(&mut token, None)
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
