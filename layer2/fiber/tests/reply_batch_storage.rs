use std::task::Poll;
use dope::core::driver::{
    route::{Epoch, KeyTag, indices::SlotIndex},
};
use dope_fiber::{
    context::Context,
    reply::{Storage, LaneIndex, Work, layout, recv::Accepted, usage},
};
use o3::base::cell::region;

pub mod common;
use common::{
    runtime,
    storage::replies::{
        builds::{GroupBuild, Rows, SCALAR, ScalarBuild, Span},
        support::{Cause, Counted, Drops, capacity},
    },
};

#[test]
fn collected_run_refunds_failed_materialization() {
    use dope_fiber::reply::input::Target;
    let bytes = b"sample";
    region::Token::scope(|mut token| {
        let layout = layout::Layout::bounded(capacity(1, 1, 1, bytes.len(), 2)).expect("reply layout");
        let arena = Storage::<Span<'_>>::try_new(layout, token.proof()).expect("reply storage")
            .try_arena::<(), ()>().expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let reply = lane.register(&mut token, Accepted::Complete, ()).expect("reply");
        let Ok(Target::Collected(input)) = lane.select(&mut token).input()
            else { panic!("collected input") };
        let Err(usage::PushError::Build((builder, 9))) = input.try_build(GroupBuild {
            rows: Rows { span: Span(bytes), values: std::num::NonZero::new(2).unwrap() },
            materialize: Err(9),
        }) else { panic!("materialization failure") };
        assert!(std::ptr::eq(builder.rows.span.0, bytes.as_slice()));
        let Ok(Target::Collected(input)) = lane.select(&mut token).input()
            else { panic!("collected input") };
        assert!(input.try_build(GroupBuild { materialize: Ok(()), ..builder }).is_ok());
        lane.complete(&mut token);
        let Poll::Ready(Ok(mut batch)) = (unsafe { reply.poll_all(&mut token, None) })
            else { panic!("completed batch") };
        drop(reply);
        let usage = usage::Usage::new(usage::Bytes::new(bytes.len()), usage::Values::new(2));
        assert_eq!(batch.len().get(), 1);
        assert_eq!(batch.usage(), usage);
        {
            let front = batch.front().expect("batch front");
            assert!(std::ptr::eq(front.as_ref().0, bytes.as_slice()));
        }
        drop(lane.try_reserve(usage).expect("returned group credit"));
    });
}

#[test]
fn terminal_poll_retains_result_and_exact_error() {
    let values = Drops::new();
    let failures = Drops::new();
    dope_test::scope::Driver::new(dope::core::driver::settings::Config::for_profile::<dope::manifold::timing::Throughput>()).with_turn(
        |turn, mut driver| {
            let site = driver.driver_ref();
            let target = site.targets::<KeyTag<0>>()
                .bind(SlotIndex::ZERO, Epoch::INITIAL).dispatch();
            let ready = site.ready().make_slot(target).expect("reply wake slot");
            let layout = layout::Layout::bounded(capacity(1, 4, 3, 3 * SCALAR.len(), 3))
                .expect("reply layout");
            let arena = Storage::try_new(layout, driver.region_token().proof()).expect("storage")
                .try_arena::<Counted<'_>, ()>().expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let response = lane.register(driver.region_token(), Accepted::Complete, ())
                .expect("reply attachment");
            {
                let mut cx = ::core::pin::pin!(Context::new(
                    ready.target(), turn.turn().app(), driver.reborrow(),
                ));
                let wake = cx.as_ref().completion();
                assert!(unsafe { response.poll_all(cx.as_mut().region_token(), Some(wake)) }.is_pending());
            }
            assert!(turn.ready().drain(|_| {}).is_none());
            assert!(lane.select(driver.region_token())
                .try_build(ScalarBuild { bytes: &SCALAR, drops: &values }).is_ok());
            assert!(turn.ready().drain(|_| {}).is_none());
            lane.complete(driver.region_token());
            assert!(turn.ready().drain(|_| {}).is_some());
            let batch = {
                let mut cx = ::core::pin::pin!(Context::new(
                    ready.target(), turn.turn().app(), driver.reborrow(),
                ));
                let wake = cx.as_ref().completion();
                let Poll::Ready(result) = (unsafe {
                    response.poll_all(cx.as_mut().region_token(), Some(wake))
                }) else { panic!("completed reply") };
                result.map_err(|error| error.failure).expect("completed batch")
            };
            drop(response);
            assert!(matches!(arena.work(), Work::Idle));
            assert_eq!(batch.iter().next().expect("retained row").bytes, SCALAR);
            let empty = lane.register(driver.region_token(), Accepted::Complete, ()).expect("empty");
            lane.complete(driver.region_token());
            assert!(matches!(
                unsafe { empty.poll_all(driver.region_token(), None) },
                Poll::Ready(Ok(batch)) if batch.len().get() == 0
            ));
            drop(empty);
            let failed = lane.register(driver.region_token(), Accepted::Complete, ()).expect("failed");
            {
                let mut cx = ::core::pin::pin!(Context::new(
                    ready.target(), turn.turn().app(), driver.reborrow(),
                ));
                let wake = cx.as_ref().completion();
                assert!(unsafe { failed.poll_all(cx.as_mut().region_token(), Some(wake)) }.is_pending());
            }
            assert!(lane.select(driver.region_token())
                .try_build(ScalarBuild { bytes: &SCALAR, drops: &values }).is_ok());
            assert!(turn.ready().drain(|_| {}).is_none());
            assert!(lane.select(driver.region_token())
                .try_fail(Counted::from(&Cause::new(17, &failures))).is_ok());
            assert!(turn.ready().drain(|_| {}).is_some());
            let Poll::Ready(Err(error)) = (unsafe { failed.poll_all(driver.region_token(), None) })
                else { panic!("failed reply") };
            failed.retire();
            assert_eq!(error.failure, Some(17));
            drop(error);
            assert_eq!(values.count(), 0);
            drop(batch);
            let ordinary = lane.register(driver.region_token(), Accepted::Collected, ()).expect("ordinary");
            {
                let mut cx = ::core::pin::pin!(Context::new(
                    ready.target(), turn.turn().app(), driver.reborrow(),
                ));
                let wake = cx.as_ref().completion();
                assert!(ordinary.poll_unit(cx.as_mut().region_token(), Some(wake)).is_pending());
            }
            assert!(lane.select(driver.region_token())
                .try_build(ScalarBuild { bytes: &SCALAR, drops: &values }).is_ok());
            assert!(turn.ready().drain(|_| {}).is_some());
            ordinary.retire();
        },
        |_| {},
        runtime::check_scope,
    );
    assert_eq!((values.count(), failures.count()), (3, 1));
}

#[test]
fn drain_retires_visited_items() {
    for stop in [2, 4] {
        let source = Drops::new();
        region::Token::scope(|mut token| {
            let layout = layout::Layout::bounded(capacity(1, 1, 4, 4, 4)).expect("reply layout");
            let arena = Storage::try_new(layout, token.proof()).expect("reply storage")
                .try_arena::<Counted<'_>, ()>().expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let reply = lane.register(&mut token, Accepted::Complete, ()).expect("reply");
            for _ in 0..4 {
                assert!(lane.select(&mut token).try_push(Counted::mixed(&source)).is_ok());
            }
            lane.complete(&mut token);
            let Poll::Ready(Ok(mut batch)) = (unsafe { reply.poll_all(&mut token, None) })
                else { panic!("completed batch") };
            drop(reply);
            let mut visited = 0;
            let mut result = Ok(());
            while let Some(front) = batch.front() {
                assert_eq!(source.count(), visited);
                assert_eq!(front.as_ref().bytes, 1);
                visited += 1;
                drop(front);
                if visited == 2 && stop == 2 { result = Err(7); break; }
            }
            assert_eq!(result, if stop == 2 { Err(7) } else { Ok(()) });
            assert_eq!(source.count(), stop);
            assert_eq!(batch.len().get(), 4 - stop);
            let returned = usage::Usage::new(usage::Bytes::new(stop), usage::Values::new(stop));
            drop(lane.try_reserve(returned).expect("returned prefix credit"));
        });
        assert_eq!(source.count(), 4);
    }
}
