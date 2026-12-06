use dope::core::driver::route::{KeyTag, indices::SlotIndex};
use dope::core::driver::schedule::{clock, ready::Readiness};
use dope::core::driver::settings::Config;
use dope::core::executor::Build as _;
use dope::core::executor::task::context::Context;
use dope::manifold::timing::Throughput;
use dope_fiber::reply;
use dope_fiber::reply::retain::Reservation;
use dope_fiber::reply::{Work, layout, recv::Accepted, usage};
use dope_test::reclaim::Events;
use o3::base::cell::region;
use o3::base::num::Epoch;
use std::{num::NonZero, task::Poll, time::Instant};

pub mod common;
use common::storage::replies::{
    builds::{SCALAR, Scalar, Span},
    support::{Cause, Counted, Drops, capacity},
};

#[test]
fn refunds_unpublished() {
    use dope_fiber::reply::input::Target;
    let bytes = b"sample";
    region::Token::scope(|mut token| {
        let layout =
            layout::Layout::bounded(capacity(1, 1, 1, bytes.len(), 2)).expect("reply layout");
        let arena = reply::raw::Storage::<Span<'_>, usage::Counted>::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<(), ()>()
            .expect("reply arena");
        let lane = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let mut batch = {
            let reply = reply::raw::Receiver::try_new(lane, &mut token, [Accepted::Complete], ())
                .expect("reply");
            let mut selected = reply::raw::Push::new(lane, &mut token);
            let Ok(Target::Collected(input)) = selected.input() else {
                panic!("collected input")
            };
            let plan = (bytes, NonZero::new(2).expect("two payload items"));
            let amount = usage::Counted::new(bytes.len() as u32, plan.1);
            let Ok(held) = input.reserve(amount) else {
                panic!("collected reservation")
            };
            drop(held);
            let Ok(Target::Collected(input)) = selected.input() else {
                panic!("collected input")
            };
            assert!(match input.reserve(amount) {
                Ok(mut held) => {
                    held.get_mut().write(Span(plan.0));
                    // SAFETY: this original six-byte plan reserved two logical rows.
                    unsafe { held.assume_init() };
                    true
                }
                Err(_) => false,
            });
            selected.complete();
            match unsafe { reply.poll_all(&mut token, None) } {
                Poll::Ready(Ok(batch)) => batch,
                _ => panic!("completed batch"),
            }
        };
        let usage = usage::Usage::new(usage::Bytes::new(bytes.len()), 2);
        assert_eq!(batch.len().get(), 1);
        assert_eq!(batch.usage(), usage);
        {
            let front = batch.front().expect("batch front");
            assert!(std::ptr::eq(front.as_ref().0.as_slice(), bytes.as_slice()));
        }
        drop(Reservation::try_new(lane, usage).expect("returned group credit"));
    });
}

#[test]
fn retains_terminal() {
    let mut reports = Events::default();
    let values = Drops::new();
    let failures = Drops::new();
    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (&values, &failures),
        &mut reports,
        |(values, failures), _, core| {
            let (_, context, control) = core.split();
            let turn = control.begin_at(clock::Sample::new(Instant::now()));
            let driver = context.context();
            let site = driver.driver_ref();
            let target = site
                .targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL)
                .dispatch();
            let ready = site.ready().make_slot(target).expect("reply wake slot");
            let layout = layout::Layout::bounded(capacity(1, 4, 3, 3 * SCALAR.len(), 3))
                .expect("reply layout");
            let arena = reply::raw::Storage::try_new(layout, driver.region_token().proof())
                .expect("storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let lane = arena
                .try_lane(reply::raw::LaneIndex::ZERO)
                .expect("reply lane");
            let batch = {
                let response = reply::raw::Receiver::try_new(
                    lane,
                    driver.region_token(),
                    [Accepted::Complete],
                    (),
                )
                .expect("reply attachment");
                {
                    let mut cx = Context::new(ready.target(), turn.turn().app(), &mut *driver);
                    let wake = cx.completion();
                    assert!(
                        unsafe { response.poll_all(cx.region_token(), Some(wake)) }.is_pending()
                    );
                }
                assert!(matches!(ready.take(), Readiness::Idle));
                assert!(
                    reply::raw::Push::new(lane, driver.region_token())
                        .try_push(Scalar {
                            bytes: SCALAR,
                            drops: values
                        })
                        .is_ok()
                );
                assert!(matches!(ready.take(), Readiness::Idle));
                reply::raw::Push::new(lane, driver.region_token()).complete();
                assert!(matches!(ready.take(), Readiness::Ready));
                let mut cx = Context::new(ready.target(), turn.turn().app(), &mut *driver);
                let wake = cx.completion();
                let Poll::Ready(result) =
                    (unsafe { response.poll_all(cx.region_token(), Some(wake)) })
                else {
                    panic!("completed reply")
                };
                result
                    .map_err(|error| error.failure)
                    .expect("completed batch")
            };

            assert!(matches!(arena.work(), Work::Idle));
            assert_eq!(batch.iter().next().expect("retained row").bytes, SCALAR);
            {
                let empty = reply::raw::Receiver::try_new(
                    lane,
                    driver.region_token(),
                    [Accepted::Complete],
                    (),
                )
                .expect("empty");
                reply::raw::Push::new(lane, driver.region_token()).complete();
                assert!(matches!(
                    unsafe { empty.poll_all(driver.region_token(), None) },
                    Poll::Ready(Ok(batch)) if batch.len().get() == 0
                ));
            }
            let error = {
                let failed = reply::raw::Receiver::try_new(
                    lane,
                    driver.region_token(),
                    [Accepted::Complete],
                    (),
                )
                .expect("failed");
                {
                    let mut cx = Context::new(ready.target(), turn.turn().app(), &mut *driver);
                    let wake = cx.completion();
                    assert!(unsafe { failed.poll_all(cx.region_token(), Some(wake)) }.is_pending());
                }
                assert!(
                    reply::raw::Push::new(lane, driver.region_token())
                        .try_push(Scalar {
                            bytes: SCALAR,
                            drops: values
                        })
                        .is_ok()
                );
                assert!(matches!(ready.take(), Readiness::Idle));
                assert!(
                    reply::raw::Push::new(lane, driver.region_token())
                        .try_fail(Counted::from(&Cause::new(17, failures)))
                        .is_ok()
                );
                assert!(matches!(ready.take(), Readiness::Ready));
                match unsafe { failed.poll_all(driver.region_token(), None) } {
                    Poll::Ready(Err(error)) => error,
                    _ => panic!("failed reply"),
                }
            };
            assert_eq!(error.failure, Some(17));
            drop(error);
            assert_eq!(values.count(), 0);
            drop(batch);
            let ordinary = reply::raw::Receiver::try_new(
                lane,
                driver.region_token(),
                [Accepted::Collected],
                (),
            )
            .expect("ordinary");
            {
                let mut cx = Context::new(ready.target(), turn.turn().app(), &mut *driver);
                let wake = cx.completion();
                assert!(
                    ordinary
                        .poll_unit(cx.region_token(), Some(wake))
                        .is_pending()
                );
            }
            assert!(
                reply::raw::Push::new(lane, driver.region_token())
                    .try_push(Scalar {
                        bytes: SCALAR,
                        drops: values
                    })
                    .is_ok()
            );
            assert!(matches!(ready.take(), Readiness::Ready));
            ordinary.retire();
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_empty();
    assert_eq!((values.count(), failures.count()), (3, 1));
}

#[test]
fn drains_visited() {
    for stop in [2, 4] {
        let source = Drops::new();
        region::Token::scope(|mut token| {
            let layout = layout::Layout::bounded(capacity(1, 1, 4, 4, 4)).expect("reply layout");
            let arena = reply::raw::Storage::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let lane = arena
                .try_lane(reply::raw::LaneIndex::ZERO)
                .expect("reply lane");
            let mut batch = {
                let reply =
                    reply::raw::Receiver::try_new(lane, &mut token, [Accepted::Complete], ())
                        .expect("reply");
                for _ in 0..4 {
                    assert!(
                        reply::raw::Push::new(lane, &mut token)
                            .try_push(Counted::mixed(&source))
                            .is_ok()
                    );
                }
                reply::raw::Push::new(lane, &mut token).complete();
                match unsafe { reply.poll_all(&mut token, None) } {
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
            assert_eq!(batch.len().get(), 4 - stop);
            let returned = usage::Usage::new(usage::Bytes::new(stop), stop);
            drop(Reservation::try_new(lane, returned).expect("returned prefix credit"));
        });
        assert_eq!(source.count(), 4);
    }
}
