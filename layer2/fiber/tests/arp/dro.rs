use dope::{core::driver::settings::Config, manifold::timing::Throughput};
use dope_fiber::reply::{
    Work,
    recv::{Accepted, attach::Error},
    store::{LaneIndex, Pending, Push},
    usage::{InsertError, Resource},
};
use dope_test::{alloc::Tracker, harness::Executor, reclaim::Events};
use o3::{base::cell::region, depot::arena::slab::Vacancy};
use std::{hint, mem, ptr, task::Poll};


use crate::common::storage::replies::{
    builds::{Phase, SCALAR, Scalar},
    support::{self, Counted, Drops, Maintenance, Setup},
};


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
            assert_eq!(batch.usage().values(), 4);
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
                let arena = Setup::try_arena::<Scalar<&[u8]>>(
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
                    let [left, right] =
                        lanes.map(|lane| Counted::try_receiver(lane, token, issue).expect("reply"));
                    let bytes = if rows == 3 { b"x".as_slice() } else { &[] };
                    for _ in 0..rows {
                        for lane in lanes {
                            let value = Scalar {
                                bytes,
                                drops: &drops,
                            };
                            assert!(Push::new(lane, token).try_push(value).is_ok());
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
                    if rows == 0 {
                        left.retire();
                        right.retire();
                        drain.try_check(session, [0, 1]).expect("release both");
                        return;
                    }
                    let mut replies = [left, right].map(Pending::from);
                    let [(first, a), (second, b)] = replies.each_ref().map(|reply| {
                        let mut next = || {
                            let Poll::Ready(Ok(Some(row))) =
                                reply.poll_stream::<support::Error>(token, None)
                            else {
                                panic!("held row")
                            };
                            row
                        };
                        (next(), (rows == 3).then(|| [next(), next()]))
                    });
                    for reply in &mut replies {
                        reply.retire_group();
                    }
                    drain.try_check(session, []).expect("owners held");
                    assert_eq!(arena.inflight().get(), 2);
                    let (data, mut credits) = first.try_split().expect("head");
                    assert!(credits.values.is_some());
                    let cloned = if rows == 3 {
                        let (_, right) = second.try_split().expect("right head");
                        assert!(right.bytes.is_some() && right.values.is_some());
                        let bytes = credits.bytes.expect("left bytes");
                        let cloned = bytes.try_clone().expect("clone bytes");
                        drop((bytes, credits.values.take(), right, data, a, b));
                        Some(cloned)
                    } else {
                        assert!(credits.bytes.is_none());
                        let measure = Tracker::begin();
                        drop((second, data));
                        assert_eq!(measure.finish().allocations, 0);
                        None
                    };
                    drain.try_check(session, [1]).expect("release right");
                    assert_eq!(arena.inflight().get(), 1);
                    let measure = Tracker::begin();
                    drop((cloned, credits.values));
                    assert_eq!(measure.finish().allocations, 0);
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
                let arena =
                    Setup::try_arena::<Scalar<&[u8]>>(issue, seed, [1, entries], [[4, 1, 4]; 2])
                        .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                assert!(lane.admission().is_ok());
                let mut reply =
                    Pending::from(Counted::try_receiver(lane, token, issue).expect("reply"));
                for index in 0..rows {
                    let bytes = if forget && index == 0 {
                        b"x".as_slice()
                    } else {
                        &[]
                    };
                    assert!(
                        Push::new(lane, token)
                            .try_push(Scalar {
                                bytes,
                                drops: &drops
                            })
                            .is_ok()
                    );
                }
                Push::new(lane, token).complete();
                let mut drain = Maintenance::new(&arena);
                let mut next = || {
                    let Poll::Ready(Ok(Some(row))) =
                        reply.poll_stream::<support::Error>(token, None)
                    else {
                        panic!("retained row")
                    };
                    row
                };
                let first = next();
                let rest = (rows == 3).then(|| (next(), next()));
                reply.retire_group();
                if let Some((middle, last)) = rest {
                    let middle = middle.try_split().expect("middle");
                    assert!(middle.0.bytes.is_empty());
                    assert_eq!(arena.inflight().get(), 1);
                    drain.try_check(session, []).expect("owners held");
                    assert!(arena.work() == Work::Idle);
                    if forget {
                        let (head, a) = first.try_split().expect("head");
                        let (tail, b) = last.try_split().expect("tail");
                        drop((head, tail));
                        mem::forget((a, b, middle));
                        assert_eq!(drops.count(), 2);
                        assert_eq!(arena.inflight().get(), 1);
                    } else {
                        drop((first, middle, last));
                        assert!(arena.work() == Work::Pending);
                        assert_eq!(arena.inflight().get(), 1);
                    }
                } else {
                    assert!(matches!(lane.admission(), Err(Vacancy::Full)));
                    assert!(matches!(
                        Counted::try_receiver(lane, token, issue),
                        Err(Error::Full { len, capacity }) if len.get() == 1 && capacity.get() == 1
                    ));
                    let (value, credits) = first.try_split().expect("data");
                    assert!(
                        value.bytes.is_empty()
                            && credits.bytes.is_none()
                            && credits.values.is_some()
                    );
                }
                if forget {
                    let (token, issue) = session.driver().regions_mut();
                    assert!(matches!(
                        Counted::try_receiver(lane, token, issue),
                        Err(Error::Full { len, capacity }) if len.get() == 1 && capacity.get() == 1
                    ));
                    return;
                }
                drain.try_check(session, [0]).expect("release");
                assert_eq!(arena.inflight().get(), 0);
                assert!(arena.work() == Work::Idle);
                if rows == 1 {
                    let (token, issue) = session.driver().regions_mut();
                    assert!(lane.admission().is_ok());
                    let next = Counted::try_receiver(lane, token, issue).expect("reply");
                    let data = Scalar {
                        bytes: b"".as_slice(),
                        drops: &drops,
                    };
                    assert!(Push::new(lane, token).try_push(data).is_ok());
                    next.retire();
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
        let [mut first_rx, mut next_rx, mut third_rx] = [(); 3].map(|()| {
            Pending::from(
                lane.try_register(&mut token, &mut issue, [Accepted::Payload], ((), None))
                    .expect("reply"),
            )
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
        assert_eq!(cause, Setup::blocked(Resource::Items, 1));
        Push::new(lane, &mut token).complete();
        let Poll::Ready(Ok(Some(first))) = first_rx.poll_first::<support::Error>(&mut token, None)
        else {
            panic!("first scalar")
        };
        first_rx.retire_group();
        assert!(Push::new(lane, &mut token).try_push(value).is_ok());
        Push::new(lane, &mut token).complete();
        let Poll::Ready(Ok(Some(second))) = next_rx.poll_first::<support::Error>(&mut token, None)
        else {
            panic!("second scalar")
        };
        next_rx.retire_group();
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
        assert_eq!(cause, Setup::blocked(Resource::Values, 1));
        drop(first);
        assert_eq!(drops.count(), 1);
        assert!(Push::new(lane, &mut token).try_push(value).is_ok());
        Push::new(lane, &mut token).complete();
        let Poll::Ready(Ok(Some(third))) = third_rx.poll_first::<support::Error>(&mut token, None)
        else {
            panic!("third scalar")
        };
        third_rx.retire_group();
        drop((second, third));
        assert_eq!(drops.count(), 3);
        assert_eq!(measure.finish().allocations, 0);
    });
}
