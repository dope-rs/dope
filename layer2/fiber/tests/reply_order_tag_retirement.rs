use dope_fiber::reply::{LaneIndex, Storage, layout, order, recv::Accepted};
use o3::base::cell::region;
use std::task::Poll;

pub mod common;
use common::storage::replies::support::{Cause, Counted, Drops, Error, capacity};

#[test]
fn retains_rows_after_tags() {
    let tags = Drops::new();
    let rows = Drops::new();
    let layout = layout::Layout::bounded(capacity(2, 4, 3, 3, 3)).expect("reply layout");
    region::Token::scope(|mut token| {
        let arena = Storage::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<Counted<'_>, Counted<'_>>()
            .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let other = arena.try_lane(LaneIndex::new::<1>()).expect("other lane");
        let done = lane
            .register(&mut token, [Accepted::Payload], Counted::data(&tags))
            .expect("done reply");
        let cutoff = lane.cutoff(&token);
        let failed = lane
            .register(&mut token, [Accepted::Payload], Counted::data(&tags))
            .expect("failed reply");
        assert!(unsafe { lane.contains_cutoff(cutoff, &token) });
        assert!(!unsafe { other.contains_cutoff(cutoff, &token) });
        assert!(cutoff != lane.cutoff(&token));
        assert!(
            lane.select(&mut token)
                .try_push(Counted::mixed(&rows))
                .is_ok()
        );
        let selected = lane.select(&mut token);
        assert!(unsafe { selected.is_cutoff(cutoff) });
        selected.complete();
        assert_eq!(tags.count(), 1);
        let mut row_place = std::mem::MaybeUninit::uninit();
        let Poll::Ready(Ok(Some(row))) = done.poll_retained::<Error>(
            &mut token,
            None,
            o3::mem::slot::raw::Vacant::new(&mut row_place),
        ) else {
            panic!("retained row")
        };
        assert!(!unsafe { lane.contains_cutoff(cutoff, &token) });
        assert_eq!(done.retire_order(&token), order::State::Detached);
        assert_eq!(rows.count(), 0);
        assert!(
            lane.select(&mut token)
                .try_fail(Counted::from(&Cause::new(7, &rows)))
                .is_ok()
        );
        assert_eq!(tags.count(), 2);
        assert_eq!(failed.retire_order(&token), order::State::Detached);
        let pending = lane
            .register(&mut token, [Accepted::Payload], Counted::data(&tags))
            .expect("pending reply");
        let cutoff = lane.cutoff(&token);
        assert_eq!(pending.retire_order(&token), order::State::Linked);
        assert!(unsafe { lane.contains_cutoff(cutoff, &token) });
        assert!(unsafe { lane.select(&mut token).is_cutoff(cutoff) });
        drop(row);
        assert_eq!(rows.count(), 1);
    });
    assert_eq!(tags.count(), 3);
    assert_eq!(rows.count(), 2);
}
