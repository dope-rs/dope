use dope::{core::driver::settings::Config, manifold::timing::Throughput};
use dope_fiber::reply::{
    Work,
    recv::{Accepted, attach::Error},
    store::{LaneIndex, Pending, Push},
    usage::{InsertError, Resource},
};
use dope_test::{alloc::Tracker, harness::Executor, reclaim::Events};
use o3::{base::cell::region, depot::arena::slab::Vacancy, mem::slot::Vacant};
use std::{
    hint,
    mem::{self, MaybeUninit},
    ptr,
    task::Poll,
};

pub mod common;

use common::storage::replies::{
    builds::{Phase, SCALAR, Scalar},
    support::{self, Counted, Drops, Maintenance, Setup},
};

#[global_allocator]
static ALLOCATOR: Tracker = Tracker::new();

#[test]
fn lifecycle_allocations() {
    for phase in [
        Phase::Register,
        Phase::Retire,
        Phase::Batch,
        Phase::ForgetBatch,
    ] {
        let drops = Drops::new();
        let measure = region::Seed::scope(&mut (), |seed, ()| {
            let Setup(mut token, mut issue, seed) = Setup::new(seed);
            let arena = Setup::try_arena::<Counted>(&issue, seed, [1, 4], [[4, 1, 4]; 2])
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let accepted = match phase {
                Phase::Register => {
                    let measure = Tracker::begin();
                    let replies = [(); 4].map(|()| {
                        Counted::try_receiver(lane, &mut token, &mut issue).expect("reply")
                    });
                    for reply in replies.into_iter().rev() {
                        reply.retire();
                    }
                    assert_eq!(measure.finish().allocations, 0);
                    return None;
                }
                Phase::Retire => Accepted::Payload,
                Phase::Batch | Phase::ForgetBatch => Accepted::Complete,
            };
            let reply = lane
                .try_register(&mut token, &mut issue, [accepted], ((), None))
                .expect("reply");
            for _ in 0..4 {
                assert!(
                    Push::new(lane, &mut token)
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
            }
            if matches!(phase, Phase::Retire) {
                reply.retire();
                assert!(arena.work() == Work::Pending);
                return Some(Tracker::begin());
            }
            Push::new(lane, &mut token).complete();
            let Poll::Ready(Ok(batch)) = Pending::from(reply).poll_all(&mut token, None) else {
                panic!("completed batch")
            };
            assert_eq!(batch.len().get(), 4);
            let measure = Tracker::begin();
            if matches!(phase, Phase::ForgetBatch) {
                mem::forget(batch);
                assert_eq!(arena.inflight().get(), 1);
                assert_eq!(drops.count(), 0);
            }
            Some(measure)
        });
        if let Some(measure) = measure {
            assert_eq!(measure.finish().allocations, 0);
            assert_eq!(drops.count(), 4);
        }
    }
}

#[test]
fn lane_release_order() {
    for (rows, expected) in [(0, 0), (1, 2), (3, 12)] {
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |session, _: &mut (), seed| {
                let limit = rows.max(1);
                let arena = Setup::try_arena::<Counted>(
                    session.driver().state_token(),
                    seed,
                    [2, 2],
                    [[2 * limit; 3], [limit; 3]],
                )
                .expect("reply arena");
                let lanes = [LaneIndex::ZERO, LaneIndex::new::<1>()]
                    .map(|index| arena.try_lane(index).expect("reply lane"));
                let mut drain = Maintenance::new(&arena);
                for round in 0..=usize::from(rows == 3) {
                    let (token, issue) = session.driver().regions_mut();
                    let [left, right] = lanes.map(|lane| {
                        let reply = Counted::try_receiver(lane, token, issue).expect("reply");
                        if rows == 1 {
                            assert!(
                                Push::new(lane, token)
                                    .try_push(Counted::data(&drops))
                                    .is_ok()
                            );
                            Push::new(lane, token).complete();
                        }
                        reply
                    });
                    if rows != 1 {
                        for _ in 0..rows {
                            for lane in lanes {
                                assert!(
                                    Push::new(lane, token)
                                        .try_push(Counted::mixed(&drops))
                                        .is_ok()
                                );
                            }
                        }
                        if round == 1 {
                            right.retire();
                            left.retire();
                            return;
                        }
                        for lane in lanes {
                            Push::new(lane, token).complete();
                        }
                    }
                    if rows == 0 {
                        left.retire();
                        right.retire();
                        drain.try_check(session, [0, 1]).expect("release both");
                        return;
                    }
                    if rows == 1 {
                        let mut a = MaybeUninit::uninit();
                        let mut b = MaybeUninit::uninit();
                        let Poll::Ready(Ok(Some(first))) =
                            left.poll_held::<support::Error>(token, None, Vacant::new(&mut a))
                        else {
                            panic!("left reply retention")
                        };
                        let Poll::Ready(Ok(Some(second))) =
                            right.poll_held::<support::Error>(token, None, Vacant::new(&mut b))
                        else {
                            panic!("right reply retention")
                        };
                        left.retire();
                        right.retire();
                        drain.try_check(session, []).expect("owners held");
                        assert_eq!(arena.inflight().get(), 2);
                        let (data, credits) = first.into_inner().into_parts();
                        assert!(credits.bytes.is_none());
                        let measure = Tracker::begin();
                        drop(second);
                        drop(data);
                        assert_eq!(measure.finish().allocations, 0);
                        assert!(credits.values.is_some());
                        drain.try_check(session, [1]).expect("release right");
                        assert_eq!(arena.inflight().get(), 1);
                        let measure = Tracker::begin();
                        drop(credits.values);
                        assert_eq!(measure.finish().allocations, 0);
                    } else {
                        let cloned = {
                            let [[a, b, c], [d, e, f]] = [&left, &right].map(|reply| {
                                [(); 3].map(|()| {
                                    let mut place = MaybeUninit::uninit();
                                    let Poll::Ready(Ok(Some(row))) = reply
                                        .poll_held::<support::Error>(
                                            token,
                                            None,
                                            Vacant::new(&mut place),
                                        )
                                    else {
                                        panic!("retained mixed row")
                                    };
                                    row.into_inner()
                                })
                            });
                            left.retire();
                            right.retire();
                            let (_a, first) = a.into_parts();
                            let bytes = first.bytes.expect("byte component");
                            let (_d, second) = d.into_parts();
                            assert!(second.bytes.is_some());
                            assert!(first.values.is_some() && second.values.is_some());
                            let cloned = bytes.try_clone().expect("clone bytes");
                            drop((b, c, e, f));
                            cloned
                        };
                        drain.try_check(session, [1]).expect("release right");
                        assert_eq!(arena.inflight().get(), 1);
                        drop(cloned);
                    }
                    drain.try_check(session, [0]).expect("release left");
                    assert_eq!(arena.inflight().get(), 0);
                }
            })
            .expect("native lifecycle");
        reports.assert_stop();
        assert_eq!(drops.count(), expected);
    }
}

#[test]
fn owner_holds_credits() {
    for (entries, rows, forget) in [(4, 3, false), (1, 3, true), (1, 1, false)] {
        let drops = Drops::new();
        let mut reports = Events(Vec::with_capacity(1));
        Executor((), Config::for_profile::<Throughput>())
            .try_run(&mut reports, |session, _: &mut (), seed| {
                let (token, issue) = session.driver().regions_mut();
                let arena = Setup::try_arena::<Counted>(issue, seed, [1, entries], [[4, 1, 4]; 2])
                    .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                if rows == 1 {
                    assert!(lane.admission().is_ok());
                }
                let reply = Counted::try_receiver(lane, token, issue).expect("reply");
                for index in 0..rows {
                    let value = if forget && index == 0 {
                        Counted::mixed(&drops)
                    } else {
                        Counted::data(&drops)
                    };
                    assert!(Push::new(lane, token).try_push(value).is_ok());
                }
                Push::new(lane, token).complete();
                let mut drain = Maintenance::new(&arena);
                if rows == 1 {
                    let mut place = MaybeUninit::uninit();
                    let Poll::Ready(Ok(Some(row))) =
                        reply.poll_held::<support::Error>(token, None, Vacant::new(&mut place))
                    else {
                        panic!("retained reply")
                    };
                    reply.retire();
                    assert!(matches!(lane.admission(), Err(Vacancy::Full)));
                    assert!(matches!(
                        Counted::try_receiver(lane, token, issue),
                        Err(Error::Full { len, capacity }) if len.get() == 1 && capacity.get() == 1
                    ));
                    let (value, credits) = row.into_inner().into_parts();
                    assert!(value.is_data());
                    assert!(credits.bytes.is_none() && credits.values.is_some());
                } else {
                    let [first, middle, last] = [(); 3].map(|()| {
                        let mut place = MaybeUninit::uninit();
                        let Poll::Ready(Ok(Some(row))) =
                            reply.poll_held::<support::Error>(token, None, Vacant::new(&mut place))
                        else {
                            panic!("retained row")
                        };
                        row.into_inner()
                    });
                    reply.retire();
                    let middle = middle.into_parts();
                    assert!(middle.0.is_data());
                    assert_eq!(arena.inflight().get(), 1);
                    drain.try_check(session, []).expect("owners held");
                    assert!(arena.work() == Work::Idle);
                    if forget {
                        let credits = {
                            let first = first.into_parts();
                            let last = last.into_parts();
                            (first.1, last.1, middle)
                        };
                        mem::forget(credits);
                        assert_eq!(drops.count(), 2);
                        let (token, issue) = session.driver().regions_mut();
                        assert_eq!(arena.inflight().get(), 1);
                        assert!(matches!(
                            Counted::try_receiver(lane, token, issue),
                            Err(Error::Full { len, capacity }) if len.get() == 1 && capacity.get() == 1
                        ));
                        return;
                    }
                    drop((first, middle, last));
                    assert!(arena.work() == Work::Pending);
                    assert_eq!(arena.inflight().get(), 1);
                }
                drain.try_check(session, [0]).expect("release");
                if rows == 1 {
                    let (token, issue) = session.driver().regions_mut();
                    assert!(lane.admission().is_ok());
                    let next = Counted::try_receiver(lane, token, issue).expect("reply");
                    assert!(Push::new(lane, token).try_push(Counted::data(&drops)).is_ok());
                    next.retire();
                } else {
                    assert_eq!(arena.inflight().get(), 0);
                    assert!(arena.work() == Work::Idle);
                }
            })
            .expect("native lifecycle");
        reports.assert_stop();
        assert_eq!(drops.count(), if entries == 1 { 2 } else { 3 });
    }
}

#[test]
fn scalar_nodes_return_data() {
    let drops = &Drops::new();
    let bytes = hint::black_box(SCALAR);
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let arena =
            Setup::try_arena::<Scalar>(&issue, seed, [1, 3], [[1, 96, 2]; 2]).expect("reply arena");
        let measure = Tracker::begin();
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let [first_rx, next_rx, third_rx] = [(); 3].map(|()| {
            lane.try_register(&mut token, &mut issue, [Accepted::Payload], ((), None))
                .expect("reply")
        });
        assert!(
            Push::new(lane, &mut token)
                .try_push(Scalar { bytes, drops })
                .is_ok()
        );
        let Err(InsertError::Backpressure { value, cause }) =
            Push::new(lane, &mut token).try_push(Scalar { bytes, drops })
        else {
            panic!("queued item")
        };
        assert_eq!(cause.into_parts(), (Resource::Items, 1, 0));
        Push::new(lane, &mut token).complete();
        let Poll::Ready(Ok(Some(first))) = first_rx.poll_first::<support::Error>(&mut token, None)
        else {
            panic!("first scalar")
        };
        first_rx.retire();
        assert!(Push::new(lane, &mut token).try_push(value).is_ok());
        Push::new(lane, &mut token).complete();
        let Poll::Ready(Ok(Some(second))) = next_rx.poll_first::<support::Error>(&mut token, None)
        else {
            panic!("second scalar")
        };
        next_rx.retire();
        let mut nodes = [first, second];
        let address = ptr::from_ref(nodes[0].get());
        nodes.swap(0, 1);
        assert_eq!(ptr::from_ref(nodes[1].get()), address);
        assert_eq!(nodes[1].get().bytes, SCALAR);
        let [second, first] = nodes;

        let Err(InsertError::Backpressure { value, cause }) =
            Push::new(lane, &mut token).try_push(Scalar { bytes, drops })
        else {
            panic!("retained values")
        };
        assert_eq!(cause.into_parts(), (Resource::Values, 1, 0));
        drop(first);
        assert_eq!(drops.count(), 1);
        assert!(Push::new(lane, &mut token).try_push(value).is_ok());
        Push::new(lane, &mut token).complete();
        let Poll::Ready(Ok(Some(third))) = third_rx.poll_first::<support::Error>(&mut token, None)
        else {
            panic!("third scalar")
        };
        third_rx.retire();
        drop((second, third));
        assert_eq!(drops.count(), 3);
        assert_eq!(measure.finish().allocations, 0);
    });
}
