use {
    dope_core::io::transfer,
    dope_net::link::egress::data::{Offset, raw::Payload as _},
    o3::{
        base::Either,
        buffer::{
            raw::Scatter as _,
            resident,
            segments::{raw::Data, scatter},
            storage,
        },
    },
};

#[test]
fn resume_keeps_owner() {
    for left in [true, false] {
        let mut source: Option<Data<'_>> = None;
        for owner in [
            storage::Shared::<resident::State<'_>>::from(b"ab".as_slice()),
            storage::Shared::<resident::State<'_>>::from(
                storage::Shared::try_copy(b"cde").expect("owner"),
            ),
            storage::Shared::<resident::State<'_>>::from(b"fghi".as_slice()),
        ] {
            let part = Data::new(owner).expect("nonempty fixture segment");
            assert!(Data::try_extend(&mut source, part).is_ok());
        }
        let source = source.expect("three fixture segments");
        let payload: Either<_, Either<&[u8], _>> = if left {
            Either::Left(source)
        } else {
            Either::Right(Either::Right(source))
        };
        let expected = b"abcdefghi";
        let mut position = (scatter::raw::Position::default(), ());
        let measured = payload.measure::<true>();
        let extent = payload.extent::<true>();
        assert_eq!(measured.0, expected.len());
        assert_eq!(extent.bytes().get(), measured.0);
        assert_eq!(extent.resident().get(), measured.1.resident_bytes);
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
        assert_eq!(payload.measure::<true>(), measured);
    }
}
