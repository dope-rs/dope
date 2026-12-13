use dope_fiber::reply::{
    layout,
    recv::Accepted,
    retain::Reservation,
    store::{Arena, LaneIndex, Push},
    usage,
};
use o3::base::cell::region;
use std::{num::NonZero, task::Poll};

pub mod common;
use common::storage::replies::{
    builds::Span,
    support::{Counted, Drops, Setup, capacity},
};

#[test]
fn holds_until_snapshot() {
    let drops = Drops::new();
    let layout = layout::Layout::bounded(capacity(1, 1, 2, 4, 4)).expect("layout");
    let reserved = usage::Usage::new(usage::Bytes::new(4), 4);
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let arena =
            Arena::<Counted<'_>, usage::Usage>::try_new(layout, &issue, seed).expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let owner = Reservation::try_new(lane, reserved).expect("payload");
        let response = lane
            .try_register(&mut token, &mut issue, [Accepted::Collected], ((), None))
            .expect("reply");
        assert!(response.poll_unit(&mut token, None).is_pending());
        assert!(matches!(
            Push::new(lane, &mut token).try_push(Counted::mixed(&drops)),
            Err(usage::InsertError::Capacity {
                cause: usage::Capacity::Unavailable(_),
                ..
            })
        ));
        assert_eq!(owner.usage(), reserved);
        drop(owner);
        assert!(
            Push::new(lane, &mut token)
                .try_push(Counted::mixed(&drops))
                .is_ok()
        );
        assert!(matches!(
            Reservation::try_new(lane, reserved),
            Err(usage::Capacity::Unavailable(_))
        ));
        Push::new(lane, &mut token).complete();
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
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let arena =
            Arena::<Span<'_>, usage::Counted, (), (), true, 0>::try_new(layout, &issue, seed)
                .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let first = lane
            .try_register(&mut token, &mut issue, [], ((), None))
            .expect("first reply");
        let cutoff = lane.cutoff(&token);
        let next = lane
            .try_register(&mut token, &mut issue, [], ((), None))
            .expect("next reply");
        let usage = usage::Counted::new(9, NonZero::<u32>::MIN);
        assert!(matches!(
            Push::new(lane, &mut token).ack(usage, Some(cutoff)),
            Ok((_, true))
        ));
        assert!(matches!(
            Push::new(lane, &mut token).ack(usage, None),
            Err(usage::InsertError::Backpressure { .. })
        ));
        assert!(first.retire_in(&mut token).is_some());
        assert!(Push::new(lane, &mut token).ack(usage, None).is_ok());
        let last = lane
            .try_register(&mut token, &mut issue, [], ((), None))
            .expect("last reply");
        let cutoff = lane.cutoff(&token);
        let bytes = b"published".as_slice();
        let mut record = Span(bytes, NonZero::<u32>::MIN);
        assert!(matches!(
            Push::new(lane, &mut token).try_complete(&mut record, Some(cutoff)),
            Err(usage::InsertError::Backpressure { cause, .. })
                if cause.into_parts() == (usage::Resource::Bytes, bytes.len(), 0)
        ));
        assert_eq!(record.0, bytes);
        assert!(next.retire_in(&mut token).is_some());
        assert!(matches!(
            Push::new(lane, &mut token).try_complete(&mut record, Some(cutoff)),
            Ok((_, true))
        ));
        assert!(record.0.is_empty());
        assert!(last.retire_in(&mut token).is_some());
    });
}
