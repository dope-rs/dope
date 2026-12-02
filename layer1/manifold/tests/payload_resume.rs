use dope_core::io::transfer;
use dope_net::link::egress::Charge;
use dope_net::link::egress::data::{Offset, position};
use o3::base::Either;
use dope_net::link::egress::data::raw::Payload as _;
use o3::buffer::{raw::Scatter as _, resident, segments, storage};

#[test]
fn resume_keeps_owner() {
    for left in [true, false] {
        let mut source = segments::Source::new();
        for owner in [
            storage::Shared::<resident::State<'_>>::from(b"ab".as_slice()),
            storage::Shared::<resident::State<'_>>::from(storage::Shared::try_copy(b"cde").expect("owner")),
            storage::Shared::<resident::State<'_>>::from(b"fghi".as_slice()),
        ] {
            assert!(source.try_append(segments::Source::from(owner)).is_ok());
        }
        let payload: Either<_, Either<&[u8], _>> = if left {
            Either::Left(source)
        } else {
            Either::Right(Either::Right(source))
        };
        let expected = b"abcdefghi";
        let mut position = position::Saved::default();
        let charge = payload.charge();
        assert_eq!(Charge::of(&payload).resident().get(), charge.resident_bytes);
        for start in [4, 7] {
            let offset = Offset::from_len(transfer::Len::try_new(start).expect("offset"));
            // SAFETY: each offset lies within the same retained payload.
            let mut cursor = unsafe { payload.resume(&mut position, offset) };
            let mut used = start;
            for chunk in cursor.take_bytes(expected.len()) {
                let bytes = chunk.bytes();
                assert_eq!(bytes, &expected[used..used + bytes.len()]);
                used += bytes.len();
            }
            assert_eq!(used, expected.len());
        }
        assert_eq!(payload.charge(), charge);
    }
}
