use std::ptr;

use dope_quic::errors::SendFailure;
use dope_quic::proto::datagram::{self, Arena, batch};
use dope_test::alloc::Tracker;
use o3::{buffer::pool::borrowed, mem::Rejected};

#[test]
fn routed_capacity() {
    assert_eq!(
        datagram::Arena::payload_max(1200, dope_quic::runtime::routing::CONNECTION_ID_LEN),
        Some(1169)
    );
}

#[test]
fn batch_limits() {
    {
        let arena = Arena::try_new(7, 1200).expect("arena");
        let source = batch::Source::<8>::try_new(&arena, 64).expect("batch source");
        assert!(source.try_acquire().is_err());
        assert_eq!(arena.available(), 7);
    }
    let arena = Arena::try_new(1, 1200).expect("arena");
    let source = batch::Source::<0>::try_new(&arena, 64).expect("batch source");
    let mut empty = source.try_acquire().expect("empty batch").finish();
    assert_eq!(empty.len(), 0);
    assert!(matches!(
        empty.try_with((), |(), _| unreachable!("empty")),
        Ok(batch::Advance::Empty)
    ));
    assert_eq!(arena.available(), 1);
    std::assert_matches!(
        batch::Source::<1>::try_new(&arena, 1200).map(drop),
        Err(borrowed::Error::Capacity {
            length: 1200, suffix: 16, capacity,
        }) if capacity.get() == 1200
    );
    let source = batch::Source::<1>::try_new(&arena, 64).expect("batch source");
    {
        let mut held = source.try_acquire().expect("packet batch");
        assert_eq!(held.prefixes_mut().len(), 1);
        let [suffix]: [&mut [u8; 0]; 1] = held.suffixes_mut();
        assert!(suffix.is_empty());
        assert!(source.try_acquire().is_err());
    }
    assert!(source.try_acquire().is_ok());
    let source = batch::Source::<1, 64>::try_new(&arena, 64).expect("complete suffix");
    let mut held = source.try_acquire().expect("packet batch");
    let [suffix]: [&mut [u8; 64]; 1] = held.suffixes_mut();
    *suffix = [7; 64];
    let mut packets = held.finish().into_packets();
    assert_eq!(packets.next().expect("encoded packet").payload(), [7; 64]);
    assert_eq!(arena.available(), 1);
}

#[test]
fn warmed_no_alloc() {
    let arena = Arena::try_new(8, 1200).expect("arena");
    let source = batch::Source::<8>::try_new(&arena, 64).expect("batch source");
    {
        let mut warm = source.try_acquire().expect("warm packet batch");
        assert_eq!(warm.prefixes_mut().len(), 8);
    }

    let span = Tracker::begin();
    let mut batch = source.try_acquire().expect("packet batch").finish();
    for left in (1..=8).rev() {
        assert_eq!(batch.len(), left);
        assert!(matches!(
            (left, batch.try_with((), |(), _| Ok(()))),
            (1, Ok(batch::Advance::Drained)) | (2.., Ok(batch::Advance::More))
        ));
    }
    let activity = span.finish();

    assert_eq!(activity.allocations, 0);
    assert_eq!(arena.available(), 8);
}

#[test]
fn writes_fixed_payload() {
    let arena = Arena::try_new(1, 32).expect("packet arena");
    let mut entered = false;
    assert!(matches!(
        arena.try_with::<17>(|_| entered = true),
        Err(datagram::Error::Storage(borrowed::Error::Capacity {
            length: 17, suffix: 16, capacity,
        })) if capacity.get() == 32
    ));
    assert!(!entered);
    assert_eq!(arena.available(), 1);
    let mut address = ptr::null();
    let (packet, activity) = Tracker::counts(|| {
        arena.try_with::<16>(|out| {
            address = out.as_ptr();
            *out = [7; 16];
        })
    });
    let packet = packet.expect("fixed payload");
    assert_eq!(activity, [0, 0]);
    assert_eq!(packet.payload().as_ptr(), address);
    assert_eq!(packet.payload(), [7; 16]);
    assert!(matches!(
        arena.try_with::<16>(|_| entered = true),
        Err(datagram::Error::Full(datagram::Full))
    ));
    assert!(!entered);
    drop(packet);
    let empty = arena.try_with::<0>(|out| {
        entered = true;
        assert!(out.is_empty());
    });
    assert!(empty.expect("empty fixed payload").payload().is_empty());
    assert!(entered);
    assert_eq!(arena.available(), 1);
}

#[test]
fn failure_keeps_position() {
    use dope_quic::security::crypto::error::Error;

    let arena = Arena::try_new(2, 1200).expect("arena");
    let source = batch::Source::<2>::try_new(&arena, 64).expect("batch source");
    let mut packets = source.try_acquire().expect("two packets").finish();
    let cause = Error::Sample {
        actual: 0,
        required: 16,
    };
    Tracker::no_alloc(|| {
        let failure = packets.try_with(7, |ctx, _| {
            Err(Rejected::new(ctx, SendFailure::Crypto(cause.clone())))
        });
        assert_eq!(
            failure.err().map(Rejected::into_parts),
            Some((7, batch::Error::Crypto { index: 0, cause }))
        );
        assert_eq!((packets.len(), arena.available()), (1, 1));
        let full = packets.try_with(8, |ctx, packet| {
            Err(Rejected::new(ctx, SendFailure::Full(packet)))
        });
        assert_eq!(
            full.err().map(Rejected::into_parts),
            Some((8, batch::Error::Full(1)))
        );
        assert_eq!((packets.len(), arena.available()), (1, 1));
        assert!(matches!(
            packets.try_with((), |(), _| Ok(())),
            Ok(batch::Advance::Drained)
        ));
        assert_eq!(arena.available(), 2);
    });
}

#[test]
fn retry_preserves_order() {
    let arena = Arena::try_new(3, 1200).expect("arena");
    let source = batch::Source::<3>::try_new(&arena, 8).expect("batch source");
    let mut writable = source.try_acquire().expect("three packets");
    for (index, payload) in writable.prefixes_mut().into_iter().enumerate() {
        payload.fill(index as u8);
    }
    let mut packets = writable.finish();
    let ((), activity) = Tracker::counts(|| {
        for (full, expected) in [
            (true, batch::Error::Full(0)),
            (false, batch::Error::Closed(0)),
        ] {
            let result = packets.try_with(full, |full, packet| {
                assert_eq!(packet.payload(), [0; 8]);
                let failure = if full {
                    SendFailure::Full(packet)
                } else {
                    SendFailure::Closed(packet)
                };
                Err(Rejected::new(full, failure))
            });
            assert_eq!(
                result.err().map(Rejected::into_parts),
                Some((full, expected))
            );
        }
    });
    assert_eq!(activity, [0, 0]);
    assert_eq!(packets.len(), 3);
    assert_eq!(arena.available(), 0);
    let mut rest = packets.into_packets();
    for value in [0, 1] {
        assert_eq!(rest.next().expect("pending packet").payload(), [value; 8]);
    }
    assert_eq!(arena.available(), 2);
    drop(rest);
    assert_eq!(arena.available(), 3);
}
