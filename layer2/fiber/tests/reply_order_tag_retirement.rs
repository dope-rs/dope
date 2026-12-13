use dope_fiber::reply::{
    layout::Layout,
    order,
    recv::Accepted,
    retain::Reservation,
    store::{Arena, LaneIndex, Push},
    usage,
};
use o3::{base::cell::region, mem::slot};
use std::{mem::MaybeUninit, task::Poll};

pub mod common;
use common::storage::replies::support::{Cause, Counted, Drops, Error, Setup, capacity};

#[test]
fn retains_rows_after_tags() {
    let tags = Drops::new();
    let rows = Drops::new();
    let layout = Layout::bounded(capacity(2, 4, 3, 3, 3)).expect("layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let arena = Arena::<_, _, Counted<'_>, Counted<'_>>::try_new(layout, &issue, seed)
            .expect("reply arena");
        let lane = arena.try_lane(LaneIndex::ZERO).expect("reply lane");
        let done = lane
            .try_register(
                &mut token,
                &mut issue,
                [Accepted::Payload],
                (Counted::data(&tags), None),
            )
            .expect("done reply");
        let cutoff = lane.cutoff(&token);
        let failed = lane
            .try_register(
                &mut token,
                &mut issue,
                [Accepted::Payload],
                (Counted::data(&tags), None),
            )
            .expect("failed reply");
        assert!(
            Push::new(lane, &mut token)
                .try_push(Counted::mixed(&rows))
                .is_ok()
        );
        let selected = Push::new(lane, &mut token);
        assert!(selected.complete_at(Some(cutoff)).1);
        assert_eq!(tags.count(), 1);
        let mut place = MaybeUninit::uninit();
        let Poll::Ready(Ok(Some(row))) =
            done.poll_held::<Error>(&mut token, None, slot::Vacant::new(&mut place))
        else {
            panic!("retained row")
        };
        assert!(lane.saved_cutoff(cutoff, &token).is_empty());
        assert_eq!(done.retire_order(&token), order::State::Detached);
        assert_eq!(rows.count(), 0);
        assert!(
            Push::new(lane, &mut token)
                .try_fail(Counted::from(&Cause::new(7, &rows)))
                .is_ok()
        );
        assert_eq!(tags.count(), 2);
        assert_eq!(failed.retire_order(&token), order::State::Detached);
        let pending = lane
            .try_register(
                &mut token,
                &mut issue,
                [Accepted::Payload],
                (Counted::data(&tags), None),
            )
            .expect("pending reply");
        let cutoff = lane.cutoff(&token);
        assert_eq!(pending.retire_order(&token), order::State::Linked);
        assert!(lane.live_cutoff(cutoff, &token) == cutoff);
        assert!(Push::new(lane, &mut token).cutoff() == cutoff);
        drop(row);
        assert_eq!(rows.count(), 1);
    });
    assert_eq!(tags.count(), 3);
    assert_eq!(rows.count(), 2);
}

#[test]
fn returns_lane_credit() {
    let layout = Layout::bounded(capacity(2, 2, 2, 4, 4)).expect("layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let mut arena =
            Arena::<(), usage::Usage, (), _>::try_new(layout, &issue, seed).expect("reply arena");
        let index = LaneIndex::new::<1>();
        let lane = arena.try_lane(index).expect("second lane");
        let usage = usage::Usage::new(usage::Bytes::new(3), 3);
        let credit = Reservation::try_new(lane, usage).expect("group credit");
        assert_eq!(credit.usage(), usage);
        let reply = lane
            .try_register(
                &mut token,
                &mut issue,
                [Accepted::Unit],
                (credit.detach(), None),
            )
            .expect("group reply");
        reply.retire();
        let mut tags = arena.drain_tags();
        let (tag, owner) = tags.pop().expect("group tag");
        let lane = owner.try_lane(index).expect("second lane");
        assert!(matches!(
            Reservation::try_new(lane, usage),
            Err(usage::Capacity::Unavailable(_))
        ));
        owner.release(tag);
        drop(Reservation::try_new(lane, usage).expect("returned group credit"));
    });
}
