use dope_fiber::reply::{self, raw::Receiver};
use dope_fiber::reply::{layout, order, recv::Accepted};
use o3::base::cell::{brand, region};
use o3::mem::slot;
use std::mem::MaybeUninit;
use std::task::Poll;

pub mod common;
use common::storage::replies::support::{Cause, Counted, Drops, Error, capacity};

#[test]
fn retains_rows_after_tags() {
    let tags = Drops::new();
    let rows = Drops::new();
    let layout = layout::Layout::bounded(capacity(2, 4, 3, 3, 3)).expect("reply layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let (_, (mut token, mut issue)) = brand::Identity::claim(seed);
        let arena = reply::raw::Storage::try_new(layout, token.proof())
            .expect("reply storage")
            .try_arena::<Counted<'_>, Counted<'_>>()
            .expect("reply arena");
        let lane = arena
            .try_lane(reply::raw::LaneIndex::ZERO)
            .expect("reply lane");
        let other = arena
            .try_lane(reply::raw::LaneIndex::new::<1>())
            .expect("other lane");
        let done = Receiver::try_new(
            lane,
            &mut token,
            &mut issue,
            [Accepted::Payload],
            Counted::data(&tags),
        )
        .expect("done reply");
        let cutoff = lane.cutoff(&token);
        let failed = Receiver::try_new(
            lane,
            &mut token,
            &mut issue,
            [Accepted::Payload],
            Counted::data(&tags),
        )
        .expect("failed reply");
        assert!(unsafe { lane.live_cutoff::<true>(cutoff, &token) } == cutoff);
        assert!(unsafe { other.live_cutoff::<false>(cutoff, &token) }.is_empty());
        assert!(cutoff != lane.cutoff(&token));
        assert!(
            reply::raw::Push::new(lane, &mut token)
                .try_push(Counted::mixed(&rows))
                .is_ok()
        );
        let selected = reply::raw::Push::new(lane, &mut token);
        assert!(unsafe { selected.is_cutoff(cutoff) });
        selected.complete();
        assert_eq!(tags.count(), 1);
        let mut place = MaybeUninit::uninit();
        let Poll::Ready(Ok(Some(row))) =
            done.poll_held::<Error>(&mut token, None, slot::Vacant::new(&mut place))
        else {
            panic!("retained row")
        };
        assert!(unsafe { lane.live_cutoff::<true>(cutoff, &token) }.is_empty());
        assert_eq!(done.retire_order(&token), order::State::Detached);
        assert_eq!(rows.count(), 0);
        assert!(
            reply::raw::Push::new(lane, &mut token)
                .try_fail(Counted::from(&Cause::new(7, &rows)))
                .is_ok()
        );
        assert_eq!(tags.count(), 2);
        assert_eq!(failed.retire_order(&token), order::State::Detached);
        let pending = Receiver::try_new(
            lane,
            &mut token,
            &mut issue,
            [Accepted::Payload],
            Counted::data(&tags),
        )
        .expect("pending reply");
        let cutoff = lane.cutoff(&token);
        assert_eq!(pending.retire_order(&token), order::State::Linked);
        assert!(unsafe { lane.live_cutoff::<false>(cutoff, &token) } == cutoff);
        assert!(unsafe { reply::raw::Push::new(lane, &mut token).is_cutoff(cutoff) });
        drop(row);
        assert_eq!(rows.count(), 1);
    });
    assert_eq!(tags.count(), 3);
    assert_eq!(rows.count(), 2);
}
