use dope_fiber::reply::{
    layout,
    layout::{Data, Entries, Error, Lanes, Layout},
    usage::Bytes,
};

use crate::common::storage::replies::support::{capacity, limit};

#[test]
fn rejects_invalid_limits() {
    let caps = capacity(2, 2, 2, 4, 4);
    assert_eq!(
        Layout::bounded(caps).expect("bounded layout").limit(),
        limit(2, 3, 3)
    );
    assert!(
        Layout::new(caps, limit(1, 4, 1))
            == Err(Error::ByteLimitUnattainable {
                requested: Bytes::new(4),
                available: Bytes::new(3),
            })
    );
    assert!(
        Layout::new(caps, limit(1, 3, 4))
            == Err(Error::ValueLimitUnattainable {
                requested: 4,
                available: 3,
            })
    );
    assert!(
        Layout::new(capacity(2, 2, 1, 4, 4), limit(2, 3, 3),)
            == Err(Error::DataLimitUnattainable {
                requested: Data::new(2),
                available: Data::new(1),
            })
    );

    assert!(
        Layout::new(capacity(3, 2, 1, 1, 1), limit(1, 1, 1),)
            == Err(Error::EntriesBelowLanes {
                entries: Entries::new(2),
                lanes: Lanes::new(3),
            })
    );

    let entries = layout::MAXIMUM_ENTRIES.get() + 1;
    assert!(
        Layout::new(capacity(1, entries, 1, 1, 1), limit(1, 1, 1),)
            == Err(Error::EntriesTooLarge {
                actual: Entries::new(entries),
                maximum: layout::MAXIMUM_ENTRIES,
            })
    );

    if let Ok(data) = usize::try_from(u64::from(u32::MAX) + 1) {
        assert!(
            Layout::new(capacity(2, 2, data, 4, 4), limit(1, 3, 3),)
                == Err(Error::DataTooLarge {
                    actual: Data::new(data),
                    maximum: layout::MAXIMUM_DATA,
                })
        );
    }
}

#[test]
fn rejects_live_pressure() {
    use dope_fiber::reply::{
        recv,
        store::{Arena, LaneIndex, Push},
        usage,
    };
    use o3::{base::cell::region, mem::credit::fair};

    use crate::common::storage::replies::support::{Cause, Counted, Drops, Setup};

    let drops = Drops::new();
    let layout = Layout::bounded(capacity(2, 2, 4, 4, 4)).expect("layout");
    region::Seed::scope(&mut (), |seed, ()| {
        let Setup(mut token, mut issue, seed) = Setup::new(seed);
        let arena =
            Arena::<Counted<'_>, usage::Usage>::try_new(layout, &issue, seed).expect("reply arena");
        let first = arena.try_lane(LaneIndex::ZERO).expect("first lane");
        let second = arena.try_lane(LaneIndex::new::<1>()).expect("second lane");
        let collect = first
            .try_register(
                &mut token,
                &mut issue,
                [recv::Accepted::Collected],
                ((), None),
            )
            .expect("collect");
        assert!(matches!(
            Counted::try_receiver(first, &mut token, &mut issue),
            Err(recv::attach::Error::Capacity {
                lane: LaneIndex::ZERO,
                cause: fair::Cause::Exhausted { axis, required: 1, available: 0 },
            }) if axis.index() == 0
        ));
        let stream = Counted::try_receiver(second, &mut token, &mut issue).expect("stream");
        for lane in [first, second, first, second] {
            assert!(
                Push::new(lane, &mut token)
                    .try_push(Counted::mixed(&drops))
                    .is_ok()
            );
        }
        let Err(row) = Push::new(first, &mut token).try_push(Counted::mixed(&drops)) else {
            panic!("full rows")
        };
        let mut cause = Counted::from(&Cause::new(7, &drops));
        cause.bytes = 1;
        let Err((cause, usage::Acquire::Capacity(block))) = Push::new(first, &mut token)
            .try_failure()
            .expect("attached front")
            .try_fail(cause)
        else {
            panic!("full bytes")
        };
        assert!(matches!(&row, usage::InsertError::Capacity {
            cause: usage::Capacity::Unavailable(reason), ..
        } if *reason == Setup::blocked(usage::Resource::Items, 1)));
        assert_eq!(
            block,
            usage::Capacity::Unavailable(Setup::blocked(usage::Resource::Bytes, 1))
        );
        assert_eq!(drops.count(), 0, "rejection preserves both owners");
        assert!(matches!(
            Push::new(second, &mut token).try_push(Counted::mixed(&drops)),
            Err(usage::InsertError::Backpressure { .. })
        ));
        drop((row, cause));
        collect.retire();
        stream.retire();
    });
    assert_eq!(drops.count(), 7);
}
