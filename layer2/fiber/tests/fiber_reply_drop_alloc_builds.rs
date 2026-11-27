use dope::core::executor::session::Completion;
use dope_fiber::reply::{LaneIndex, usage::PushError};
use dope_test::{alloc, reclaim::Events};

use crate::common::runtime;
pub mod common;

use dope_fiber::reply::recv;
use dope_test::alloc::Tracker;
use o3::base::cell::region;
use std::task::Poll;

use crate::common::storage::replies::{
    builds::*,
    support::{self, Counted, Drops, Error as ReplyError, Maintenance},
};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn register_allocates_none() {
    let mut allocs = None;

    region::Token::scope(|mut token| {
        let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
        {
            let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO);
            let lane = (lane).expect("lane exists");
            let measure = Tracker::begin();
            {
                let replies = std::array::from_fn::<_, 4, _>(|_| {
                    lane.register(&mut token, recv::Accepted::Payload, ())
                        .expect("reply")
                });
                for registration in replies.into_iter().rev() {
                    registration.retire();
                }
            }
            allocs = Some(measure.finish().allocations);
        };
    });

    assert_eq!(allocs, Some(0));
}

#[test]
fn reject_skips_build() {
    use dope_fiber::reply::usage;

    for collected in [false, true] {
        let drops = Drops::new();
        region::Token::scope(|mut token| {
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena =
                    dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, token.proof())
                        .expect("reply storage")
                        .try_arena::<Counted<'_>, ()>()
                        .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                let accepted = if collected {
                    recv::Accepted::Collected
                } else {
                    recv::Accepted::Payload
                };
                let response = lane.register(&mut token, accepted, ()).expect("reply");
                for index in 0..4 {
                    let value = Counted {
                        failure: None,
                        bytes: usize::from(index == 0),
                        drops: &drops,
                    };
                    assert!(lane.select(&mut token).try_push(value).is_ok());
                }

                let mut built = false;
                let result = lane.select(&mut token).try_build(Probe {
                    built: &mut built,
                    drops: &drops,
                });
                let builder = match (collected, result) {
                    (false, Err(PushError::Backpressure { builder, cause })) => {
                        assert_eq!(
                            cause.into_parts(),
                            (
                                usage::Resource::Items,
                                usage::Required::new(1),
                                usage::Available::new(0),
                            )
                        );
                        builder
                    }
                    (true, Err(PushError::Capacity { builder, cause })) => {
                        assert_eq!(
                            cause,
                            usage::Capacity::Limit {
                                resource: usage::Resource::Items,
                                current: usage::Current::new(4),
                                added: usage::Added::new(1),
                                limit: usage::Limit::new(4),
                            }
                        );
                        builder
                    }
                    _ => panic!("full reply"),
                };
                assert!(!*builder.built);
                if !collected {
                    for (bytes, expected) in [
                        (
                            2,
                            usage::Capacity::Limit {
                                resource: usage::Resource::Bytes,
                                current: usage::Current::new(1),
                                added: usage::Added::new(2),
                                limit: usage::Limit::new(1),
                            },
                        ),
                        (
                            usize::MAX,
                            usage::Capacity::Arithmetic {
                                resource: usage::Resource::Bytes,
                                current: usage::Current::new(1),
                                added: usage::Added::new(usize::MAX),
                            },
                        ),
                    ] {
                        let value = Counted {
                            failure: None,
                            bytes,
                            drops: &drops,
                        };
                        let value = match lane.select(&mut token).try_push(value) {
                            Err(usage::InsertError::Capacity { value, cause }) => {
                                assert_eq!(cause, expected);
                                value
                            }
                            _ => panic!("permanent rejection"),
                        };
                        assert_eq!(value.bytes, bytes);
                    }
                }

                response.retire();
            };
        });

        assert_eq!(drops.count(), if collected { 4 } else { 6 });
    }
}

#[test]
fn build_failure_rolls_back() {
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
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<Counted<'_>>::try_new(layout, proof)
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO);
                let lane = (lane).expect("lane exists");
                {
                    let failed = lane
                        .register(session.driver().region_token(), recv::Accepted::Payload, ())
                        .expect("reply registration");
                    assert!(matches!(
                        lane.select(session.driver().region_token()).try_build(Fail),
                        Err(PushError::Build(Reject))
                    ));
                    lane.complete(session.driver().region_token());
                    failed.retire();
                }
                let mut maintenance = Maintenance::new(&arena, &drops);
                maintenance
                    .try_drain(&mut session, &mut finish)
                    .expect("finalize reply maintenance");
                let released = maintenance.released.drain(..);
                assert!(released.map(|lane| lane.index().get()).eq([0]));

                let next = lane
                    .register(session.driver().region_token(), recv::Accepted::Payload, ())
                    .expect("reply registration");
                for _ in 0..4 {
                    assert!(
                        lane.select(session.driver().region_token())
                            .try_push(Counted::data(&drops))
                            .is_ok(),
                        "build failure must return every global credit"
                    );
                }
                next.retire();
            };
        }),
        &mut reports,
        runtime::check_scope,
    );
    runtime::check_reclaimed(&reports.0);

    assert_eq!(drops.count(), 4);
}

#[test]
fn first_retains_until_terminal() {
    use dope_fiber::reply::{layout, order::Front, usage};

    use crate::common::storage::replies::support::{Cause, limit};

    for failed in [false, true] {
        let drops = Drops::new();
        let failures = Drops::new();
        region::Token::scope(|mut token| {
            let layout = layout::Layout::single(layout::Entries::new(1), limit(1, 1, 1))
                .expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<_>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                let reply = lane
                    .register(&mut token, recv::Accepted::First, ())
                    .expect("reply registration");
                let reserve = lane
                    .try_reserve(usage::Usage::new(usage::Bytes::ZERO, usage::Values::new(1)))
                    .expect("reserve value credit");
                assert!(matches!(
                    lane.select(&mut token).try_build(Fail),
                    Err(PushError::Capacity {
                        cause: usage::Capacity::Unavailable(_),
                        ..
                    })
                ));
                drop(reserve);
                assert!(matches!(
                    lane.select(&mut token).try_build(Fail),
                    Err(PushError::Build(Reject))
                ));
                assert!(
                    lane.select(&mut token)
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
                let mut built = false;
                assert!(
                    lane.select(&mut token)
                        .try_build(Probe {
                            built: &mut built,
                            drops: &drops,
                        })
                        .is_ok()
                );
                assert!(!built);
                assert!(
                    lane.select(&mut token)
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
                assert_eq!(drops.count(), 1);
                assert!(matches!(lane.select(&mut token).front(), Front::Open));
                let mut place = std::mem::MaybeUninit::uninit();
                assert!(
                    reply
                        .poll_retained::<ReplyError>(
                            &mut token,
                            None,
                            o3::mem::slot::Vacant::new(&mut place)
                        )
                        .is_pending()
                );
                if failed {
                    assert!(
                        lane.select(&mut token)
                            .try_fail(Counted::from(&Cause::new(7, &failures)))
                            .is_ok()
                    );
                } else {
                    lane.complete(&mut token);
                }
                let Poll::Ready(output) = reply.poll_retained::<ReplyError>(
                    &mut token,
                    None,
                    o3::mem::slot::Vacant::new(&mut place),
                ) else {
                    panic!("terminal reply")
                };
                reply.retire();
                if failed {
                    assert!(matches!(output, Err(ReplyError::Failed(Some(7)))));
                } else {
                    let (first, _credits) = output
                        .expect("first retained item")
                        .expect("first row")
                        .into_inner()
                        .into_parts();
                    assert_eq!(first.bytes, 1);
                    assert_eq!(drops.count(), 1);
                }
            };
        });
        assert_eq!(drops.count(), 2);
        assert_eq!(failures.count(), usize::from(failed));
    }
}
