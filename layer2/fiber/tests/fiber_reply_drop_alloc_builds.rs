use dope_fiber::reply;
use dope_fiber::reply::retain::Reservation;
use dope_fiber::reply::{input, usage};
use dope_test::alloc;
use o3::mem::slot;
use std::{array, mem::MaybeUninit, ptr};

pub mod common;

use dope_fiber::reply::recv;
use dope_test::alloc::Tracker;
use o3::base::cell::region;
use std::task::Poll;

use crate::common::storage::replies::support::{self, Counted, Drops, Error};

#[global_allocator]
static ALLOCATOR: alloc::Tracker = Tracker::new();

#[test]
fn register_allocates_none() {
    let mut allocs = None;

    region::Token::scope(|mut token| {
        let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
        {
            let arena =
                reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
            let lane = arena.try_lane(reply::raw::LaneIndex::ZERO);
            let lane = (lane).expect("lane exists");
            let measure = Tracker::begin();
            {
                let replies = array::from_fn::<_, 4, _>(|_| {
                    reply::raw::Receiver::try_new(
                        lane,
                        &mut token,
                        [recv::Accepted::Payload],
                        (),
                    )
                    .expect("reply")
                });
                for reply in replies.into_iter().rev() {
                    reply.retire();
                }
            }
            allocs = Some(measure.finish().allocations);
        };
    });

    assert_eq!(allocs, Some(0));
}

#[test]
fn reject_skips_build() {
    for group in [false, true] {
        let drops = Drops::new();
        region::Token::scope(|mut token| {
            let layout = support::layout(1, 4, [[4, 1, 4]; 2]).expect("reply layout");
            {
                let arena = reply::raw::Storage::<Counted<'_>, usage::Usage>::try_new(
                    layout,
                    token.proof(),
                )
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("reply lane");
                let accepted = if group {
                    recv::Accepted::Collected
                } else {
                    recv::Accepted::Payload
                };
                let response = reply::raw::Receiver::try_new(lane, &mut token, [accepted], ())
                    .expect("reply");
                for index in 0..4 {
                    let value = Counted {
                        failure: None,
                        bytes: usize::from(index == 0),
                        drops: &drops,
                    };
                    assert!(
                        reply::raw::Push::new(lane, &mut token)
                            .try_push(value)
                            .is_ok()
                    );
                }

                let mut selected = reply::raw::Push::new(lane, &mut token);
                let target = selected.input().expect("reply input");
                let amount = usage::Usage::new(usage::Bytes::ZERO, 1);
                let cause = match target {
                    input::Target::Single(single) => single.reserve(amount).err(),
                    input::Target::Collected(group) => group.reserve(amount).err(),
                    input::Target::Discard => panic!("reply target"),
                }
                .expect("full reply");
                match (group, cause) {
                    (false, usage::Acquire::Backpressure(cause)) => {
                        assert_eq!(
                            cause.into_parts(),
                            (
                                usage::Resource::Items,
                                1,
                                0,
                            )
                        );
                    }
                    (true, usage::Acquire::Capacity(cause)) => {
                        assert_eq!(
                            cause,
                            usage::Capacity::Limit {
                                resource: usage::Resource::Items,
                                current: 4,
                                added: 1,
                                limit: 4,
                            }
                        );
                    }
                    _ => panic!("full reply"),
                }
                if !group {
                    for (bytes, expected) in [
                        (
                            2,
                            usage::Capacity::Limit {
                                resource: usage::Resource::Bytes,
                                current: 1,
                                added: 2,
                                limit: 1,
                            },
                        ),
                        (
                            usize::MAX,
                            usage::Capacity::Arithmetic {
                                resource: usage::Resource::Bytes,
                                current: 1,
                                added: usize::MAX,
                            },
                        ),
                    ] {
                        let value = Counted {
                            failure: None,
                            bytes,
                            drops: &drops,
                        };
                        let value = match reply::raw::Push::new(lane, &mut token).try_push(value) {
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

        assert_eq!(drops.count(), if group { 4 } else { 6 });
    }
}

#[test]
fn retains_first() {
    use dope_fiber::reply::{layout, order::Front};

    use crate::common::storage::replies::support::{Cause, limit};

    for failed in [false, true] {
        let drops = Drops::new();
        let failures = Drops::new();
        region::Token::scope(|mut token| {
            let layout = layout::Layout::single(layout::Entries::new(1), limit(1, 1, 1))
                .expect("reply layout");
            {
                let arena = reply::raw::Storage::<_, _>::try_new(layout, token.proof())
                    .expect("reply storage")
                    .try_arena::<Counted<'_>, ()>()
                    .expect("reply arena");
                let lane = arena
                    .try_lane(reply::raw::LaneIndex::ZERO)
                    .expect("reply lane");
                let reply = reply::raw::Receiver::try_new(
                    lane,
                    &mut token,
                    [recv::Accepted::First],
                    (),
                )
                .expect("reply reply");
                let reserve = Reservation::try_new(
                    lane,
                    usage::Usage::new(usage::Bytes::ZERO, 1),
                )
                .expect("reserve value credit");
                let mut place = MaybeUninit::uninit();
                let value = slot::raw::Vacant::new(&mut place).insert(Counted::mixed(&drops));
                let address = ptr::from_ref(&*value);
                let amount = usage::Footprint::footprint(&*value);
                let value = match reply::raw::Push::new(lane, &mut token).try_insert(value) {
                    Err(usage::InsertError::Capacity { value, cause }) => {
                        assert!(matches!(cause, usage::Capacity::Unavailable(_)));
                        Some(value)
                    }
                    _ => None,
                }
                .expect("reserved value credit rejects the original owner");
                assert_eq!(ptr::from_ref(&*value), address);
                assert_eq!(drops.count(), 0);
                drop(reserve);
                let mut selected = reply::raw::Push::new(lane, &mut token);
                let input::Target::Single(single) = selected.input().expect("first input")
                else {
                    panic!("first input");
                };
                let held = single.reserve(amount).ok().expect("first reservation");
                drop(held);
                assert!(
                    reply::raw::Push::new(lane, &mut token)
                        .try_insert(value)
                        .is_ok()
                );
                assert!(matches!(
                    reply::raw::Push::new(lane, &mut token).input(),
                    Ok(input::Target::Discard)
                ));
                assert!(
                    reply::raw::Push::new(lane, &mut token)
                        .try_push(Counted::data(&drops))
                        .is_ok()
                );
                assert_eq!(drops.count(), 1);
                assert!(matches!(
                    reply::raw::Push::new(lane, &mut token).front(),
                    Front::Open
                ));
                let mut place = MaybeUninit::uninit();
                assert!(
                    reply
                        .poll_held::<Error>(&mut token, None, slot::raw::Vacant::new(&mut place))
                        .is_pending()
                );
                if failed {
                    assert!(
                        reply::raw::Push::new(lane, &mut token)
                            .try_fail(Counted::from(&Cause::new(7, &failures)))
                            .is_ok()
                    );
                } else {
                    reply::raw::Push::new(lane, &mut token).complete();
                }
                let Poll::Ready(output) =
                    reply.poll_held::<Error>(&mut token, None, slot::raw::Vacant::new(&mut place))
                else {
                    panic!("terminal reply")
                };
                reply.retire();
                if failed {
                    assert!(matches!(output, Err(Error::Failed(Some(7)))));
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
