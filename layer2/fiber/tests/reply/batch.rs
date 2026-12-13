use dope::core::driver::schedule::ready::Readiness;
use dope::core::driver::settings::Config;
use dope::manifold::timing::Throughput;
use dope_fiber::reply::retain::Reservation;
use dope_fiber::reply::{Work, layout::Layout, recv::Accepted, usage};
use dope_fiber::reply::{
    input::Target,
    store::{Arena, LaneIndex, Pending, Push},
};
use dope_fiber::task::context::Context;
use dope_test::harness::Executor;
use dope_test::turn::Harness;
use o3::base::cell::region;
use std::{num::NonZero, ptr, task::Poll};

use crate::common::storage::replies::{
    builds::{CopyRow, Refuse, SCALAR, Scalar, Span},
    support::{Cause, Counted, Drops, Setup, capacity},
};

#[test]
fn refunds_unpublished() {
    let bytes = b"sample";
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let layout = Layout::bounded(capacity(1, 1, 1, bytes.len(), 2)).expect("layout");
        let arena = Arena::<Span<'_>, usage::Counted, ()>::try_new(layout, &issue, seed)
            .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let (mut batch, cutoff) = {
            let reply = lane
                .try_register(&mut token, &mut issue, [Accepted::Complete], ((), None))
                .expect("reply");
            let cutoff = lane.cutoff(&token);
            assert!(!cutoff.is_empty());
            let mut selected = Push::new(lane, &mut token);
            let Ok(Target::Collected(input)) = selected.input() else {
                panic!("collected input")
            };
            let mut plan = Span(bytes, NonZero::new(2).expect("two payload items"));
            let amount = usage::Footprint::footprint(&plan);
            assert!(matches!(input.try_record(Refuse(amount)), Ok(Err(()))));
            let Ok(Target::Collected(input)) = selected.input() else {
                panic!("collected input")
            };
            assert!(matches!(input.try_record(&mut plan), Ok(Ok(()))));
            selected.complete();
            match Pending::from(reply).poll_all(&mut token, None) {
                Poll::Ready(Ok(batch)) => (batch, cutoff),
                _ => panic!("completed batch"),
            }
        };
        let usage = usage::Usage::new(usage::Bytes::new(bytes.len()), 2);
        assert_eq!(batch.usage(), usage);
        {
            let front = batch.front().expect("batch front");
            assert!(lane.saved_cutoff(cutoff, &token).is_empty());
            assert!(ptr::eq(front.as_ref().0, bytes.as_slice()));
        }
        let excess = usage::Usage::new(usage::Bytes::new(7), 2);
        assert!(matches!(
            Reservation::try_new(lane, excess),
            Err(usage::Capacity::Unavailable(cause))
                if cause == Setup::blocked(usage::Resource::Bytes, 1)
        ));
        drop(Reservation::try_new(lane, usage).expect("returned group credit"));
    });
}

#[test]
fn wakes_by_acceptance() {
    use o3::buffer::{View, hold, resident, storage::Owned};
    use o3::mem::rc;

    let values = Drops::new();
    let failures = Drops::new();
    Executor((), Config::for_profile::<Throughput>())
        .try_clean(|core, domain: &mut resident::Domain, seed| {
            let data = View::new(b"sample".as_slice());
            let (seed, funds) = seed.split();
            let (batches, first) = seed.split();
            let budget = domain.try_budget(data.len(), funds).expect("budget").any();
            let mut address = ptr::null();
            let ready = Harness::try_root(core.driver_ref()).expect("reply wake slot");
            let (token, issue) = core.driver().regions_mut();
            let layout = Layout::bounded(capacity(1, 1, 1, data.len(), 1)).expect("layout");
            let arena = Arena::<
                Owned<resident::Budget<'_>>,
                usage::Counted,
                rc::Error,
                (),
                false,
                1,
                _,
            >::try_new(layout, issue, first)
            .expect("arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("lane");
            let reply = lane
                .try_register(token, issue, [Accepted::First], ((), None))
                .expect("reply");
            let mut reply = Pending::from(reply);
            assert!(
                reply
                    .poll_stream::<rc::Error>(token, Some(ready.target().into()))
                    .is_pending()
            );
            {
                let mut push = Push::new(lane, token);
                let Ok(Target::Single(input)) = push.input() else {
                    panic!("first input")
                };
                let _charge = budget.try_charge(data.len()).expect("occupy budget");
                assert!(matches!(
                    input.try_record(CopyRow {
                        data,
                        budget,
                        address: &mut address,
                    }),
                    Ok(Err(hold::Error::Resident(resident::AllocError::Budget(error))))
                        if error.available == 0 && error.requested.get() == data.len()
                ));
            }
            assert!(matches!(ready.take(), Readiness::Idle));
            assert!(reply.poll_stream::<rc::Error>(token, None).is_pending());
            let mut push = Push::new(lane, token);
            let Ok(Target::Single(input)) = push.input() else {
                panic!("lost first")
            };
            assert!(matches!(
                input.try_record(CopyRow {
                    data,
                    budget,
                    address: &mut address,
                }),
                Ok(Ok(()))
            ));
            assert!(matches!(ready.take(), Readiness::Ready));
            assert!(matches!(push.input(), Ok(Target::Discard)));
            push.complete();
            assert!(matches!(ready.take(), Readiness::Idle));
            let Poll::Ready(Ok(mut batch)) = reply.poll_all(token, None) else {
                panic!("completed batch")
            };
            assert_eq!(
                batch.usage(),
                usage::Usage::new(usage::Bytes::new(data.len()), 1)
            );
            let front = batch.front().expect("row");
            assert!(ptr::eq(front.as_ref(), address));
            assert_eq!(front.as_ref().as_ref(), data.as_slice());
            drop(front);
            assert_eq!(budget.resident(), 0);
            drop(batch);
            drop(arena);
            let (_, context, control) = core.split();
            let turn = control.begin();
            let mut cx = Context::new(ready.target(), turn.turn().app(), context.context());
            let wake = cx.completion();
            let (token, issue) = cx.driver().regions_mut();
            let layout = Layout::bounded(capacity(1, 4, 3, 3 * SCALAR.len(), 3)).expect("layout");
            let arena =
                Arena::<_, _, Counted<'_>>::try_new(layout, issue, batches).expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let mut held = None;
            for failed in [false, true] {
                let response = lane
                    .try_register(token, issue, [Accepted::Complete], ((), None))
                    .expect("reply attachment");
                let mut terminal = Pending::from(response);
                assert!(terminal.poll_all(token, Some(wake)).is_pending());
                assert!(matches!(ready.take(), Readiness::Idle));
                let row = Scalar {
                    bytes: SCALAR,
                    drops: &values,
                };
                assert!(Push::new(lane, token).try_push(row).is_ok());
                assert!(matches!(ready.take(), Readiness::Idle));
                if failed {
                    let cause = Counted::from(&Cause::new(17, &failures));
                    assert!(
                        Push::new(lane, token)
                            .try_failure()
                            .expect("attached front")
                            .try_fail(cause)
                            .is_ok()
                    );
                } else {
                    Push::new(lane, token).complete();
                }
                assert!(matches!(ready.take(), Readiness::Ready));
                let Poll::Ready(result) = terminal.poll_all(token, (!failed).then_some(wake))
                else {
                    panic!("completed reply")
                };
                if failed {
                    assert!(matches!(result, Err(error) if error.failure == Some(17)));
                    continue;
                }
                let batch = result
                    .map_err(|error| error.failure)
                    .expect("completed batch");
                assert!(matches!(arena.work(), Work::Idle));
                assert_eq!(batch.iter().next().expect("retained row").bytes, SCALAR);
                held = Some(batch);
                let empty = lane
                    .try_register(token, issue, [Accepted::Complete], ((), None))
                    .expect("empty");
                Push::new(lane, token).complete();
                assert!(matches!(
                    Pending::from(empty).poll_all(token, None),
                    Poll::Ready(Ok(batch)) if batch.iter().next().is_none()
                ));
            }
            assert_eq!(values.count(), 0);
            drop(held);
            let ordinary = lane
                .try_register(token, issue, [Accepted::Collected], ((), None))
                .expect("ordinary");
            assert!(ordinary.poll_unit(token, Some(wake)).is_pending());
            let row = Scalar {
                bytes: SCALAR,
                drops: &values,
            };
            assert!(Push::new(lane, token).try_push(row).is_ok());
            assert!(matches!(ready.take(), Readiness::Ready));
            ordinary.retire();
        })
        .expect("driver lifecycle");
    assert_eq!((values.count(), failures.count()), (3, 1));
}

#[test]
fn drains_visited() {
    for stop in [2, 4] {
        let source = Drops::new();
        region::Seed::scope(&mut (), |seed, ()| {
            let Setup(mut token, mut issue, seed) = Setup::new(seed);
            let layout = Layout::bounded(capacity(1, 1, 4, 4, 4)).expect("layout");
            let arena =
                Arena::<_, _, Counted<'_>>::try_new(layout, &issue, seed).expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let mut batch = {
                let reply = lane
                    .try_register(&mut token, &mut issue, [Accepted::Complete], ((), None))
                    .expect("reply");
                for _ in 0..4 {
                    assert!(
                        Push::new(lane, &mut token)
                            .try_push(Counted::mixed(&source))
                            .is_ok()
                    );
                }
                Push::new(lane, &mut token).complete();
                match Pending::from(reply).poll_all(&mut token, None) {
                    Poll::Ready(Ok(batch)) => batch,
                    _ => panic!("completed batch"),
                }
            };
            let mut visited = 0;
            let mut result = Ok(());
            while let Some(front) = batch.front() {
                assert_eq!(source.count(), visited);
                assert_eq!(front.as_ref().bytes, 1);
                visited += 1;
                drop(front);
                if visited == 2 && stop == 2 {
                    result = Err(7);
                    break;
                }
            }
            assert_eq!(result, if stop == 2 { Err(7) } else { Ok(()) });
            assert_eq!(source.count(), stop);
            assert_eq!(batch.usage().values(), 4 - stop);
            let returned = usage::Usage::new(usage::Bytes::new(stop), stop);
            drop(Reservation::try_new(lane, returned).expect("returned prefix credit"));
        });
        assert_eq!(source.count(), 4);
    }
}
