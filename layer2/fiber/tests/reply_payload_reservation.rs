use dope_fiber::reply::{LaneIndex, Storage, layout, recv::Accepted, usage};
use o3::base::cell::region;
use std::task::Poll;

pub mod common;
use common::storage::replies::support::{Counted, Drops, capacity};

#[test]
fn holds_until_snapshot() {
    let drops = Drops::new();
    let layout = layout::Layout::bounded(capacity(1, 1, 2, 4, 4)).expect("reply layout");
    let reserved = usage::Usage::new(usage::Bytes::new(4), usage::Values::new(4));
    region::Token::scope(|mut token| {
        let arena = Storage::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<Counted<'_>, ()>()
            .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let owner = lane.try_reserve(reserved).expect("payload");
        let response = lane
            .register(&mut token, [Accepted::Collected], ())
            .expect("reply");
        assert!(response.poll_unit(&mut token, None).is_pending());
        assert!(matches!(
            lane.select(&mut token).try_push(Counted::mixed(&drops)),
            Err(usage::InsertError::Capacity {
                cause: usage::Capacity::Unavailable(_),
                ..
            })
        ));
        assert_eq!(owner.usage(), reserved);
        drop(owner);
        assert!(
            lane.select(&mut token)
                .try_push(Counted::mixed(&drops))
                .is_ok()
        );
        assert!(matches!(
            lane.try_reserve(reserved),
            Err(usage::Capacity::Unavailable(_))
        ));
        lane.complete(&mut token);
        assert!(matches!(
            response.poll_unit(&mut token, None),
            Poll::Ready(Ok(()))
        ));
        response.retire();
    });
    assert_eq!(drops.count(), 2);
}
