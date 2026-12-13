use dope_fiber::reply::{
    input::Target,
    order::Front,
    recv::Accepted,
    retain::Reservation,
    store::{LaneIndex, Push},
    usage::{Acquire, Bytes, Capacity, Footprint, InsertError, Resource, Usage},
};
use o3::{base::cell::region, mem::slot::Vacant};
use std::{mem::MaybeUninit, ptr, task::Poll};

pub mod common;

use common::storage::replies::{
    builds::Refuse,
    support::{Cause, Counted, Drops, Error, Setup},
};

#[test]
fn reject_skips_build() {
    for accepted in [Accepted::Payload, Accepted::Collected] {
        let drops = Drops::new();
        region::Seed::scope(&mut (), |seed, ()| {
            let Setup(mut token, mut issue, seed) = Setup::new(seed);
            let arena = Setup::try_arena::<Counted>(&issue, seed, [1, 4], [[4, 1, 4]; 2])
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let response = lane
                .try_register(&mut token, &mut issue, [accepted], ((), None))
                .expect("reply");
            for bytes in [1, 0, 0, 0] {
                let value = Counted::payload(&drops, bytes);
                assert!(Push::new(lane, &mut token).try_push(value).is_ok());
            }
            let mut selected = Push::new(lane, &mut token);
            let amount = Usage::new(Bytes::ZERO, 1);
            let (record, cause) = match selected.input().expect("reply input") {
                Target::Single(single) => single.try_record(Refuse(amount)),
                Target::Collected(group) => group.try_record(Refuse(amount)),
                Target::Discard => panic!("reply target"),
            }
            .err()
            .expect("full reply");
            assert_eq!(record.0, amount);
            match (accepted, cause) {
                (Accepted::Collected, Acquire::Capacity(cause)) => {
                    assert_eq!(
                        cause,
                        Capacity::Limit {
                            resource: Resource::Items,
                            current: 4,
                            added: 1,
                            limit: 4
                        }
                    );
                }
                (Accepted::Payload, Acquire::Backpressure(cause)) => {
                    assert_eq!(cause.into_parts(), (Resource::Items, 1, 0));
                    for (bytes, expected) in [
                        (
                            2,
                            Capacity::Limit {
                                resource: Resource::Bytes,
                                current: 1,
                                added: 2,
                                limit: 1,
                            },
                        ),
                        (
                            usize::MAX,
                            Capacity::Arithmetic {
                                resource: Resource::Bytes,
                                current: 1,
                                added: usize::MAX,
                            },
                        ),
                    ] {
                        let value = Counted::payload(&drops, bytes);
                        let Err(InsertError::Capacity { value, cause }) =
                            Push::new(lane, &mut token).try_push(value)
                        else {
                            panic!("permanent rejection")
                        };
                        assert_eq!(cause, expected);
                        assert_eq!(value.bytes, bytes);
                    }
                }
                _ => panic!("full reply"),
            }
            response.retire();
        });
        assert_eq!(
            drops.count(),
            if matches!(accepted, Accepted::Collected) {
                4
            } else {
                6
            }
        );
    }
}

#[test]
fn retains_first() {
    for failed in [false, true] {
        let drops = Drops::new();
        let failures = Drops::new();
        region::Seed::scope(&mut (), |seed, ()| {
            let Setup(mut token, mut issue, seed) = Setup::new(seed);
            let arena = Setup::try_arena::<Counted>(&issue, seed, [1, 1], [[1; 3]; 2])
                .expect("reply arena");
            let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
            let reply = lane
                .try_register(&mut token, &mut issue, [Accepted::First], ((), None))
                .expect("reply");
            let reserve = Reservation::try_new(lane, Usage::new(Bytes::ZERO, 1))
                .expect("reserve value credit");
            let mut place = MaybeUninit::uninit();
            let value = Vacant::new(&mut place).insert(Counted::mixed(&drops));
            let address = ptr::from_ref(&*value);
            let amount = value.footprint();
            let Err(InsertError::Capacity {
                value,
                cause: Capacity::Unavailable(_),
            }) = Push::new(lane, &mut token).try_push(value)
            else {
                panic!("reserved value credit")
            };
            assert_eq!(ptr::from_ref(&*value), address);
            assert_eq!(drops.count(), 0);
            drop(reserve);
            let mut selected = Push::new(lane, &mut token);
            let Target::Single(single) = selected.input().expect("first input") else {
                panic!("first input")
            };
            assert!(matches!(single.try_record(Refuse(amount)), Ok(Err(()))));
            assert!(Push::new(lane, &mut token).try_push(value).is_ok());
            assert!(matches!(
                Push::new(lane, &mut token).input(),
                Ok(Target::Discard)
            ));
            assert!(
                Push::new(lane, &mut token)
                    .try_push(Counted::data(&drops))
                    .is_ok()
            );
            assert_eq!(drops.count(), 1);
            assert!(matches!(Push::new(lane, &mut token).front(), Front::Open));
            let mut place = MaybeUninit::uninit();
            assert!(
                reply
                    .poll_held::<Error>(&mut token, None, Vacant::new(&mut place))
                    .is_pending()
            );
            if failed {
                let failure = Counted::from(&Cause::new(7, &failures));
                assert!(Push::new(lane, &mut token).try_fail(failure).is_ok());
            } else {
                Push::new(lane, &mut token).complete();
            }
            let Poll::Ready(output) =
                reply.poll_held::<Error>(&mut token, None, Vacant::new(&mut place))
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
        });
        assert_eq!(drops.count(), 2);
        assert_eq!(failures.count(), usize::from(failed));
    }
}
