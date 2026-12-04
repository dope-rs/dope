use dope_fiber::reply;
use dope_fiber::reply::{
    layout,
    layout::{Data, Entries, Error, Lanes, Layout},
    usage::Bytes,
};

pub mod common;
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
    use dope_fiber::reply::{recv, usage};
    use o3::base::cell::region;

    use crate::common::storage::replies::support::{Cause, Counted, Drops};

    let drops = Drops::new();
    let layout = Layout::bounded(capacity(2, 2, 4, 4, 4)).expect("bounded layout");
    region::Token::scope(|mut token| {
        {
            let arena = reply::raw::Storage::<_, usage::Usage>::try_new(layout, token.proof())
                .expect("reply storage")
                .try_arena::<Counted<'_>, ()>()
                .expect("reply arena");
            let first = arena
                .try_lane(reply::raw::LaneIndex::ZERO)
                .expect("first lane");
            let second = arena
                .try_lane(reply::raw::LaneIndex::new::<1>())
                .expect("second lane");
            let collect = reply::raw::Receiver::try_new(
                first,
                &mut token,
                [recv::Accepted::Collected],
                (),
            )
            .expect("collect");
            let stream = reply::raw::Receiver::try_new(
                second,
                &mut token,
                [recv::Accepted::Payload],
                (),
            )
            .expect("stream");
            for _ in 0..2 {
                assert!(
                    reply::raw::Push::new(first, &mut token)
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
                assert!(
                    reply::raw::Push::new(second, &mut token)
                        .try_push(Counted::mixed(&drops))
                        .is_ok()
                );
            }
            let row = reply::raw::Push::new(first, &mut token)
                .try_push(Counted::mixed(&drops))
                .err()
                .expect("collection must reject live pressure");
            assert!(matches!(
                &row,
                usage::InsertError::Capacity {
                    cause: usage::Capacity::Unavailable(cause),
                    ..
                } if cause.into_parts() == (
                    usage::Resource::Items,
                    1,
                    0
                )
            ));
            let mut cause = Counted::from(&Cause::new(7, &drops));
            cause.bytes = 1;
            let cause = reply::raw::Push::new(first, &mut token)
                .try_fail(cause)
                .err()
                .expect("collection failure must reject live pressure");
            assert!(matches!(
                &cause,
                usage::InsertError::Capacity {
                    cause: usage::Capacity::Unavailable(cause),
                    ..
                } if cause.into_parts() == (
                    usage::Resource::Bytes,
                    1,
                    0
                )
            ));
            assert_eq!(drops.count(), 0, "rejection preserves both owners");
            assert!(matches!(
                reply::raw::Push::new(second, &mut token).try_push(Counted::mixed(&drops)),
                Err(usage::InsertError::Backpressure { .. })
            ));
            drop((row, cause));
            collect.retire();
            stream.retire();
        };
    });
    assert_eq!(drops.count(), 7);
}
