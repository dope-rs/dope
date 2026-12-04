use dope::core::driver::settings::Config;
use dope::core::executor::Build as _;
use dope::manifold::timing::Throughput;
use dope_fiber::reply::{self, recv::attach::Error, usage};
use dope_test::reclaim::Events;

pub mod common;

use dope_fiber::reply::recv;
use o3::{
    base::cell::region,
    mem::{credit::fair, slot},
};
use std::{mem::MaybeUninit, task::Poll};

use crate::common::storage::replies::support::{self, Cause, Counted, Drops, Maintenance};

#[test]
fn deferral_holds_credit() {
    use crate::common::storage::replies::support::limit;
    use dope_fiber::reply::layout;

    let failures = Drops::new();
    let values = Drops::new();
    region::Token::scope(|mut token| {
        let layout =
            layout::Layout::single(layout::Entries::new(2), limit(1, 1, 1)).expect("reply layout");
        let arena =
            reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
        let lane = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let source =
            reply::raw::Receiver::try_new(lane, &mut token, [recv::Accepted::Payload], ())
                .expect("reply");
        let mut failure = Counted::from(&Cause::new(7, &failures));
        failure.bytes = 1;
        assert!(
            reply::raw::Push::new(lane, &mut token)
                .try_fail(failure)
                .is_ok()
        );
        let next =
            reply::raw::Receiver::try_new(lane, &mut token, [recv::Accepted::Payload], ())
                .expect("reply");
        assert_eq!(failures.count(), 0);
        let (value, cause) =
            match reply::raw::Push::new(lane, &mut token).try_push(Counted::mixed(&values)) {
                Err(usage::InsertError::Backpressure { value, cause }) => (value, cause),
                _ => panic!("failure credit"),
            };
        let (resource, required, avail) = cause.into_parts();
        assert_eq!(
            (resource, required, avail),
            (usage::Resource::Bytes, 1, 0)
        );
        let Poll::Ready(Err(failure)) = source.poll_unit(&mut token, None) else {
            panic!("deferred failure")
        };
        source.retire();
        assert_eq!(failure.failure, Some(7));
        assert_eq!(failures.count(), 0);
        assert!(
            reply::raw::Push::new(lane, &mut token)
                .try_push(value)
                .is_ok()
        );
        drop(failure);
        next.retire();
    });
    assert_eq!(failures.count(), 1);
}

#[test]
fn attach_credit() {
    region::Token::scope(|mut token| {
        let layout = support::layout(2, 2, [[2; 3], [1; 3]]).expect("reply layout");
        {
            let arena =
                reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
            let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
            let lane = (lane).expect("lane exists");

            let first =
                reply::raw::Receiver::try_new(lane, &mut token, [recv::Accepted::Payload], ())
                    .expect("reply");
            let result =
                reply::raw::Receiver::try_new(lane, &mut token, [recv::Accepted::Payload], ());
            assert!(matches!(
                result,
                Err(Error::Capacity {
                    lane: reply::raw::LaneIndex::ZERO,
                    cause: fair::Cause::Exhausted {
                        axis,
                        required,
                        available,
                    },
                }) if axis.index() == 0 && required == 1 && available == 0
            ));
            first.retire();
        };
    });
}

#[test]
fn terminal_follows_values() {
    use crate::common::storage::replies::builds::{SCALAR, Scalar};

    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout =
                support::layout(1, 1, [[4, 2 * SCALAR.len() + 1, 4]; 2]).expect("reply layout");
            {
                let arena = reply::raw::Storage::<_, usage::Bytes>::try_new(layout, proof)
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let lane = (arena.try_lane(reply::raw::LaneIndex::ZERO)).expect("lane exists");
                let response = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Complete],
                    (),
                )
                .expect("reply registration");
                for _ in 0..2 {
                    assert!(
                        reply::raw::Push::new(lane, session.driver().region_token())
                            .try_push(Scalar {
                                bytes: SCALAR,
                                drops: &drops
                            })
                            .is_ok()
                    );
                }
                let mut failure = Counted::from(&Cause::new(7, &drops));
                failure.bytes = 2;
                let (mut failure, cause) =
                    match reply::raw::Push::new(lane, session.driver().region_token())
                        .try_failure()
                        .expect("attached front")
                        .try_fail(failure)
                    {
                        Err((value, usage::Acquire::Capacity(cause))) => Some((value, cause)),
                        _ => None,
                    }
                    .expect("terminal limit");
                assert_eq!(
                    cause,
                    usage::Capacity::Limit {
                        resource: usage::Resource::Bytes,
                        current: 2 * SCALAR.len(),
                        added: 2,
                        limit: 2 * SCALAR.len() + 1,
                    }
                );
                assert_eq!(drops.count(), 0);
                failure.bytes = 0;
                assert!(
                    reply::raw::Push::new(lane, session.driver().region_token())
                        .try_fail(failure)
                        .is_ok()
                );

                for expected in 1..=2 {
                    let Poll::Ready(Ok(Some(row))) = response
                        .poll_stream::<support::Error>(session.driver().region_token(), None)
                    else {
                        panic!("queued row")
                    };
                    assert_eq!(row.get().bytes, SCALAR);
                    drop(row);
                    assert_eq!(drops.count(), expected);
                }
                assert!(matches!(
                    response.poll_stream::<support::Error>(session.driver().region_token(), None),
                    Poll::Ready(Err(support::Error::Failed(Some(7))))
                ));
                response.retire();

                let mut drain = Maintenance::new(&arena, &drops);
                drain
                    .try_drain(session)
                    .expect("finalize failed reply maintenance");
                let released = drain.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));
                let next = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply registration");
                next.retire();
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_stop();

    assert_eq!(drops.count(), 3);
}

#[test]
fn reuse_waits_for_owner() {
    let drops = Drops::new();
    let mut reports = Events(Vec::with_capacity(1));

    ().run(
        Config::for_profile::<Throughput>(),
        (),
        (),
        &mut reports,
        |(), _, session| {
            let proof = session.driver().region_token().proof();
            let layout = support::layout(1, 1, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = (arena.try_lane(reply::raw::LaneIndex::ZERO)).expect("lane exists");
                assert!(lane.admission(session.driver().region_token()).is_ok());
                let response = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply");
                assert!(
                    reply::raw::Push::new(lane, session.driver().region_token())
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
                reply::raw::Push::new(lane, session.driver().region_token()).complete();

                let mut drain = Maintenance::new(&arena, &drops);
                {
                    let mut place = MaybeUninit::uninit();
                    let Poll::Ready(Ok(Some(retained))) = response.poll_held::<support::Error>(
                        session.driver().region_token(),
                        None,
                        slot::raw::Vacant::new(&mut place),
                    ) else {
                        panic!("retained reply")
                    };
                    response.retire();

                    assert!(matches!(
                        lane.admission(session.driver().region_token()),
                        Err(o3::depot::arena::slab::Vacancy::Full)
                    ));
                    let result = reply::raw::Receiver::try_new(
                        lane,
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    );
                    assert!(matches!(
                        result,
                        Err(Error::Full { len, capacity })
                            if len.get() == 1 && capacity.get() == 1
                    ));
                    let (value, held) = retained.into_inner().into_parts();
                    assert!(value.is_data());
                    let (bytes, values) = held.into_parts();
                    assert!(bytes.is_none());
                    assert!(values.is_some());
                }
                drain
                    .try_drain(session)
                    .expect("finalize retained owner maintenance");
                assert!(lane.admission(session.driver().region_token()).is_ok());
                let next = reply::raw::Receiver::try_new(
                    lane,
                    session.driver().region_token(),
                    [recv::Accepted::Payload],
                    (),
                )
                .expect("reply");
                let released = drain.released.drain(..);
                assert!(
                    released.map(|lane| lane.index().get()).eq([0]),
                    "retained-owner retirement reports its exact lane"
                );
                assert!(
                    reply::raw::Push::new(lane, session.driver().region_token())
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
                next.retire();
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_stop();

    assert_eq!(drops.count(), 2);
}

#[test]
fn releases_stay_distinct() {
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
                let arena =
                    reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, proof)
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let left = (arena.try_lane(reply::raw::LaneIndex::ZERO)).expect("left lane");
                let right =
                    (arena.try_lane(reply::raw::LaneIndex::new::<1>())).expect("right lane");
                {
                    let left_rx = reply::raw::Receiver::try_new(
                        left,
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply registration");
                    let right_rx = reply::raw::Receiver::try_new(
                        right,
                        session.driver().region_token(),
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("right reply");
                    reply::raw::Push::new(left, session.driver().region_token()).complete();
                    reply::raw::Push::new(right, session.driver().region_token()).complete();
                    left_rx.retire();
                    right_rx.retire();
                }

                let mut drain = Maintenance::new(&arena, &drops);
                drain
                    .try_drain(session)
                    .expect("finalize multi-lane reply maintenance");
                let released = drain.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0, 1]));
            };
        },
        |result| {
            result.expect("driver lifecycle");
        },
    );
    reports.assert_stop();
}
