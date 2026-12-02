use dope_fiber::reply::{LaneIndex, input, usage};
use dope_test::alloc;

pub mod common;

use dope_fiber::reply::recv;
use dope_test::alloc::Tracker;
use o3::base::cell::region;
use std::task::Poll;

use crate::common::storage::replies::support::{self, Counted, Drops, Error as ReplyError};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn register_allocates_none() {
    let mut allocs = None;

    region::Token::scope(|mut token| {
        let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
        {
            let arena = dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(
                layout,
                token.proof(),
            )
            .expect("reply storage")
            .try_arena::<Counted<'_>, ()>()
            .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO);
            let lane = (lane).expect("lane exists");
            let measure = Tracker::begin();
            {
                let replies = std::array::from_fn::<_, 4, _>(|_| {
                    lane.register(&mut token, [recv::Accepted::Payload], ())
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
    for collected in [false, true] {
        let drops = Drops::new();
        region::Token::scope(|mut token| {
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<Counted<'_>, usage::Usage>::try_new(
                    layout,
                    token.proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                let accepted = if collected {
                    recv::Accepted::Collected
                } else {
                    recv::Accepted::Payload
                };
                let response = lane.register(&mut token, [accepted], ()).expect("reply");
                for index in 0..4 {
                    let value = Counted {
                        failure: None,
                        bytes: usize::from(index == 0),
                        drops: &drops,
                    };
                    assert!(lane.select(&mut token).try_push(value).is_ok());
                }

                let target = lane.select(&mut token).input().expect("reply input");
                let amount = usage::Usage::new(usage::Bytes::ZERO, usage::Values::new(1));
                let cause = match target {
                    input::Target::Single(single) => single.reserve(amount).err(),
                    input::Target::Collected(collected) => collected.reserve(amount).err(),
                    input::Target::Discard => panic!("reply target"),
                }
                .expect("full reply");
                match (collected, cause) {
                    (false, usage::Acquire::Backpressure(cause)) => {
                        assert_eq!(
                            cause.into_parts(),
                            (
                                usage::Resource::Items,
                                usage::Required::new(1),
                                usage::Available::new(0),
                            )
                        );
                    }
                    (true, usage::Acquire::Capacity(cause)) => {
                        assert_eq!(
                            cause,
                            usage::Capacity::Limit {
                                resource: usage::Resource::Items,
                                current: usage::Current::new(4),
                                added: usage::Added::new(1),
                                limit: usage::Limit::new(4),
                            }
                        );
                    }
                    _ => panic!("full reply"),
                }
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
fn first_retains_until_terminal() {
    use dope_fiber::reply::{layout, order::Front};

    use crate::common::storage::replies::support::{Cause, limit};

    for failed in [false, true] {
        let drops = Drops::new();
        let failures = Drops::new();
        region::Token::scope(|mut token| {
            let layout = layout::Layout::single(layout::Entries::new(1), limit(1, 1, 1))
                .expect("reply layout");
            {
                let arena = dope_fiber::reply::Storage::<_, _>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
                let reply = lane
                    .register(&mut token, [recv::Accepted::First], ())
                    .expect("reply registration");
                let reserve = lane
                    .try_reserve(usage::Usage::new(usage::Bytes::ZERO, usage::Values::new(1)))
                    .expect("reserve value credit");
                let mut value_place = std::mem::MaybeUninit::uninit();
                let value =
                    o3::mem::slot::raw::Vacant::new(&mut value_place).insert(Counted::mixed(&drops));
                let address = std::ptr::from_ref(&*value);
                let amount = usage::Footprint::footprint(&*value);
                let value = match lane.select(&mut token).try_push_from(value) {
                    Err(usage::InsertError::Capacity { value, cause }) => {
                        assert!(matches!(cause, usage::Capacity::Unavailable(_)));
                        Some(value)
                    }
                    _ => None,
                }
                .expect("reserved value credit rejects the original owner");
                assert_eq!(std::ptr::from_ref(&*value), address);
                assert_eq!(drops.count(), 0);
                drop(reserve);
                let input::Target::Single(single) =
                    lane.select(&mut token).input().expect("first input")
                else {
                    panic!("first input");
                };
                let unpublished = single.reserve(amount).ok().expect("first reservation");
                drop(unpublished);
                assert!(lane.select(&mut token).try_push_from(value).is_ok());
                assert!(matches!(
                    lane.select(&mut token).input(),
                    Ok(input::Target::Discard)
                ));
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
                            o3::mem::slot::raw::Vacant::new(&mut place)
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
                    o3::mem::slot::raw::Vacant::new(&mut place),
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
