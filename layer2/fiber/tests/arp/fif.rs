use dope::core::driver::{
    route::{KeyTag, indices::SlotIndex},
    schedule::{self, ready::Readiness},
    settings::Config,
};
use dope_fiber::{
    reply::{
        Work,
        recv::Accepted,
        retain::Reservation,
        store::{LaneIndex, Pending, Push},
        usage::{Acquire, Bytes, InsertError, Resource, Usage},
    },
    task::context::Context,
};
use dope_test::{alloc::Tracker, harness::Executor, turn::Harness};
use o3::base::num::Epoch;
use std::task::Poll;


use crate::common::{
    runtime::profile,
    storage::replies::{
        builds::{SCALAR, Scalar},
        support::{Counted, Drops, Error, Maintenance, Setup},
    },
};


#[test]
fn same_reply_wakes() {
    let drops = &Drops::new();
    Executor((), Config::for_profile::<profile::Tasks>())
        .try_clean::<()>(|session, (), seed| {
            let (_, context, control) = session.split();
            let root = Harness::try_root(context.driver_ref()).expect("ready slot");
            let driver = context.context();
            let (token, issue) = driver.regions_mut();
            let arena = Setup::try_arena::<Scalar>(
                issue,
                seed,
                [1, 2],
                [[4, 4 * SCALAR.len(), 4], [1, SCALAR.len(), 1]],
            )
            .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            lane.bind_retire(root.target());
            let older = lane
                .try_register(token, issue, [Accepted::Payload], ((), None))
                .expect("older");
            assert!(
                Push::new(lane, token)
                    .try_push(Scalar {
                        bytes: SCALAR,
                        drops
                    })
                    .is_ok()
            );
            Push::new(lane, token).complete();
            let current = lane
                .try_register(token, issue, [Accepted::Payload], ((), None))
                .expect("current");
            let usage = Usage::new(Bytes::new(3 * SCALAR.len()), 3);
            let reserve = Reservation::try_new(lane, usage).expect("reserve remaining credit");
            let Err(InsertError::Backpressure { value, .. }) =
                Push::new(lane, token).try_push(Scalar {
                    bytes: SCALAR,
                    drops,
                })
            else {
                panic!("global pressure")
            };
            drop(reserve);
            assert!(Push::new(lane, token).try_push(value).is_ok());
            let Err((failure, Acquire::Backpressure(cause))) = Push::new(lane, token)
                .try_failure()
                .expect("attached front")
                .try_fail(Counted::data(drops))
            else {
                panic!("local pressure")
            };
            assert_eq!(cause, Setup::blocked(Resource::Values, 1));
            assert_eq!(drops.count(), 0);
            let _ = root.take();
            for expected in [Work::Pending, Work::Idle] {
                Maintenance::step(control, token, &arena);
                assert!(arena.work() == expected);
            }
            assert!(matches!(root.take(), Readiness::Idle));

            let [mut older, mut current] = [older, current].map(Pending::from);
            let held = [(&older, false), (&current, true)].map(|(response, wakes)| {
                let turn = control.begin();
                let result = {
                    let mut context = Context::new(root.target(), turn.turn().app(), &mut *driver);
                    let wake = context.completion();
                    response.poll_stream::<Error>(context.region_token(), Some(wake))
                };
                let Poll::Ready(Ok(Some(value))) = result else {
                    panic!("queued value")
                };
                assert_eq!(matches!(root.take(), Readiness::Ready), wakes);
                value
            });
            assert!(
                Push::new(lane, driver.region_token())
                    .try_failure()
                    .expect("attached front")
                    .try_fail(failure)
                    .is_ok()
            );
            assert_eq!(lane.depth(driver.region_token()).get(), 0);
            assert_eq!(drops.count(), 0);
            assert!(held.iter().all(|value| value.get().bytes == SCALAR));
            current.retire_group();
            older.retire_group();
        })
        .expect("native lifecycle");
    assert_eq!(drops.count(), 3);
}

#[test]
fn waiter_rounds() {
    for cancel in [false, true] {
        let drops = Drops::new();
        Executor((), Config::for_profile::<profile::Tasks>())
            .try_clean::<()>(|session, (), seed| {
                let (_, context, control) = session.split();
                let core = context.driver_ref();
                let observer = if cancel {
                    None
                } else {
                    Some(Harness::try_root(core).expect("source slot"))
                };
                let indices = if cancel { [2, 3] } else { [1, 2] };
                let roots = indices.map(|index| {
                    let route = core
                        .targets::<KeyTag<0>>()
                        .bind(SlotIndex::from(index), Epoch::INITIAL)
                        .dispatch();
                    core.ready().make_slot(route).expect("waiter slot")
                });
                let (token, issue) = context.context().regions_mut();
                let (count, sizes) = if cancel {
                    (4, [[8, 800, 8], [1, 500, 1]])
                } else {
                    (3, [[6, 600, 6], [1, 400, 1]])
                };
                let arena = Setup::try_arena::<Scalar<&[u8]>>(issue, seed, [count; 2], sizes)
                    .expect("reply arena");
                let [first, second, third] = [
                    LaneIndex::ZERO,
                    LaneIndex::new::<1>(),
                    LaneIndex::new::<2>(),
                ]
                .map(|index| arena.try_lane(index).expect("reply lane"));
                let payload = |len| Scalar {
                    bytes: &[0; 400][..len],
                    drops: &drops,
                };
                let source = Counted::try_receiver(first, token, issue).expect("reply");
                if cancel {
                    let fourth = arena.try_lane(LaneIndex::new::<3>()).expect("reply lane");
                    let [next, left, right] = [second, third, fourth]
                        .map(|lane| Counted::try_receiver(lane, token, issue).expect("reply"));
                    for (lane, root) in [third, fourth].into_iter().zip(&roots) {
                        lane.bind_retire(root.target());
                    }
                    for (lane, bytes, accepted) in [
                        (first, 400, true),
                        (second, 200, true),
                        (third, 300, false),
                        (fourth, 300, false),
                    ] {
                        let value = payload(bytes);
                        assert_eq!(Push::new(lane, token).try_push(value).is_ok(), accepted);
                    }
                    for root in &roots {
                        let _ = root.take();
                    }
                    next.retire();
                    Push::new(second, token).complete();
                    for turn in 0..10 {
                        if turn == 2 {
                            fourth.deactivate(token);
                        }
                        Maintenance::step(control, token, &arena);
                        for root in &roots {
                            assert!(matches!(root.take(), Readiness::Idle));
                        }
                    }
                    assert!(arena.work() == Work::Idle);
                    source.retire();
                    Push::new(first, token).complete();
                    let mut woken = [0_usize; 2];
                    for _ in 0..8 {
                        Maintenance::step(control, token, &arena);
                        for (root, count) in roots.iter().zip(&mut woken) {
                            *count += usize::from(matches!(root.take(), Readiness::Ready));
                        }
                    }
                    assert_eq!(woken, [1, 0]);
                    assert!(arena.work() == Work::Idle);
                    left.retire();
                    right.retire();
                    return;
                }

                let observer = observer.as_ref().expect("source slot");
                let mut source = Pending::from(source);
                assert!(Push::new(first, token).try_push(payload(400)).is_ok());
                Push::new(first, token).complete();
                let Poll::Ready(Ok(Some(row))) = source.poll_first::<Error>(token, None) else {
                    panic!("retained reply")
                };
                source.retire_group();
                let (data, held) = row.try_split().expect("credit split");
                drop(data);
                assert!(held.bytes.is_some());
                let lanes = [second, third];
                let replies =
                    lanes.map(|lane| Counted::try_receiver(lane, token, issue).expect("waiter"));
                for (lane, root) in lanes.into_iter().zip(&roots) {
                    lane.bind_retire(root.target());
                    let value = payload(200);
                    assert!(matches!(
                        Push::new(lane, token).try_push(value),
                        Err(InsertError::Backpressure { .. })
                    ));
                }
                let _ = observer.take();
                for root in &roots {
                    let _ = root.take();
                }
                let measure = Tracker::begin();
                drop(held.bytes);
                let allocs = measure.finish();
                assert!(held.values.is_some());
                assert_eq!((allocs.allocations, allocs.allocated_bytes), (0, 0));
                assert!(arena.work() == Work::Pending);
                assert!(matches!(observer.take(), Readiness::Idle));
                for root in &roots {
                    assert!(matches!(root.take(), Readiness::Idle));
                }
                let mut done = [false; 2];
                for _ in 0..3 {
                    let turn = control.begin();
                    {
                        let work = turn.turn().app();
                        let _share = work.share::<{ schedule::LIMIT }>();
                        assert_eq!(work.remaining(), 1);
                        for _ in 0..3 {
                            arena.maintain(work, token);
                        }
                        assert_eq!(work.remaining(), 0);
                    }
                    assert!(!matches!(observer.take(), Readiness::Ready));
                    for ((lane, root), seen) in lanes.into_iter().zip(&roots).zip(&mut done) {
                        if matches!(root.take(), Readiness::Ready) {
                            assert!(!*seen);
                            let value = payload(200);
                            assert!(Push::new(lane, token).try_push(value).is_ok());
                            *seen = true;
                        }
                    }
                    if done == [true; 2] {
                        break;
                    }
                }
                assert_eq!(done, [true; 2]);
                for reply in replies {
                    reply.retire();
                }
            })
            .expect("native lifecycle");
    }
}
