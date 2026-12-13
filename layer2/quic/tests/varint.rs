use dope_quic::wire::{
    Mark, Packed,
    stream::Id,
    varint::{Error, VarInt},
};
use o3::base::num::bounded;

#[test]
fn canonicalizes_width() {
    assert!(matches!(
        VarInt::decode(&[0x40]),
        Err(Error::Underflow {
            actual: 1,
            required: 2
        }),
    ));
    assert!(VarInt::decode(&[0x40, 0]) == Ok((VarInt::ZERO, 2)));
}

#[test]
fn bounds_packed_wire() {
    const MAX: u64 = 1 << 60;
    for (raw, wire) in [
        (0, &[0][..]),
        (63, &[0x3f][..]),
        (64, &[0x40, 0x40][..]),
        (16_383, &[0x7f, 0xff][..]),
        (16_384, &[0x80, 0, 0x40, 0][..]),
        (1_073_741_823, &[0xbf, 0xff, 0xff, 0xff][..]),
        (1_073_741_824, &[0xc0, 0, 0, 0, 0x40, 0, 0, 0][..]),
        (MAX, &[0xd0, 0, 0, 0, 0, 0, 0, 0][..]),
        (VarInt::MAX, &[0xff; 8][..]),
    ] {
        let value = VarInt::new(raw).expect("wire vector fits a QUIC integer");
        assert_eq!(value.get(), raw);
        assert_eq!(usize::from(value.encoded_len()), wire.len());
        let packed = value.pack();
        assert_eq!(packed.as_ref(), wire);
        assert_eq!(VarInt::decode(packed.as_ref()), Ok((value, wire.len())));
        if raw <= MAX {
            let count = bounded::U64::<0, MAX>::new(raw).expect("stream count");
            assert_eq!(VarInt::from(count), value);
        }
        if let Ok(len) = usize::try_from(raw) {
            assert_eq!(VarInt::try_from(len).expect("payload length"), value);
        }
        let id = Id::try_from(raw).expect("stream ID");
        for mark in [Mark::Clear, Mark::Set] {
            let stored = Packed::new(id, mark);
            assert_eq!(stored.id(), id);
            assert!(stored.mark() == mark);
        }
    }
    for raw in [0, 63, 64, u8::MAX] {
        assert!(Some(VarInt::from_u8(raw)) == VarInt::new(u64::from(raw)));
    }
}

#[test]
fn retains_rejected_length() {
    assert!(VarInt::new(VarInt::MAX + 1).is_none());
    for value in [Id::MAX + 1, u64::MAX] {
        assert_eq!(Id::try_from(value), Err(Error::TooLarge { value }));
    }
    if usize::BITS > 62 {
        let value = usize::MAX;
        assert!(matches!(VarInt::try_from(value), Err(error) if error.value.get() == value));
    }
}
