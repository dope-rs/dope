use dope_fiber::reply::retain::Reservation;
use dope_fiber::reply::{self, raw::Receiver};
use dope_fiber::reply::{layout, recv::Accepted, usage};
use o3::base::cell::{brand, region};
use std::{num::NonZero, task::Poll};

pub mod common;
use common::storage::replies::support::{Counted, Drops, capacity};

#[test]
fn holds_until_snapshot() {
    let drops = Drops::new();
    let layout = layout::Layout::bounded(capacity(1, 1, 2, 4, 4)).expect("reply layout");
    let reserved = usage::Usage::new(usage::Bytes::new(4), 4);
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena = reply::raw::Storage::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<Counted<'_>, ()>()
            .expect("reply arena");
        let lane = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let owner = Reservation::try_new(lane, reserved).expect("payload");
        let response = Receiver::try_new(lane, &mut token, &mut issue, [Accepted::Collected], ())
            .expect("reply");
        assert!(response.poll_unit(&mut token, None).is_pending());
        assert!(matches!(
            reply::raw::Push::new(lane, &mut token).try_push(Counted::mixed(&drops)),
            Err(usage::InsertError::Capacity {
                cause: usage::Capacity::Unavailable(_),
                ..
            })
        ));
        assert_eq!(owner.usage(), reserved);
        drop(owner);
        assert!(
            reply::raw::Push::new(lane, &mut token)
                .try_push(Counted::mixed(&drops))
                .is_ok()
        );
        assert!(matches!(
            Reservation::try_new(lane, reserved),
            Err(usage::Capacity::Unavailable(_))
        ));
        reply::raw::Push::new(lane, &mut token).complete();
        assert!(matches!(
            response.poll_unit(&mut token, None),
            Poll::Ready(Ok(()))
        ));
        response.retire();
    });
    assert_eq!(drops.count(), 2);
}

#[test]
fn retires_acknowledgement() {
    let bytes = usage::Bytes::new(9);
    let layout = layout::Layout::one(
        layout::Lanes::new(1),
        layout::Entries::new(2),
        bytes,
        2,
        bytes,
        1,
    )
    .expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena =
            reply::raw::Storage::<(), usage::Counted, true, 0>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<(), ()>()
                .expect("reply arena");
        let lane = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let first = Receiver::try_new(lane, &mut token, &mut issue, [], ()).expect("first reply");
        let cutoff = lane.cutoff(&token);
        let next = Receiver::try_new(lane, &mut token, &mut issue, [], ()).expect("next reply");
        let usage = usage::Counted::new(9, NonZero::<u32>::MIN);
        assert!(matches!(
            reply::raw::Push::new(lane, &mut token).ack(usage, Some(cutoff)),
            Ok((_, true))
        ));
        assert!(matches!(
            reply::raw::Push::new(lane, &mut token).ack(usage, None),
            Err(usage::InsertError::Backpressure { .. })
        ));
        assert!(first.retire_in(&mut token).is_some());
        assert!(
            reply::raw::Push::new(lane, &mut token)
                .ack(usage, None)
                .is_ok()
        );
        assert!(next.retire_in(&mut token).is_some());
    });
}
