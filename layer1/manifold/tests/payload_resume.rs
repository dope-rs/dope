use {
    dope_core::io::transfer,
    dope_net::link::egress::data::{Offset, Payload as _},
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
        let parts: [storage::Shared<resident::State<'_>>; 3] = [
            b"ab".as_slice().into(),
            storage::Shared::try_copy(b"cde").expect("owner").into(),
            b"fghi".as_slice().into(),
        ];
        for owner in parts {
            let part = Data::new(owner).expect("nonempty fixture segment");
            assert!(Data::try_extend(&mut source, part).is_ok());
        }
        let source = scatter::raw::Retained::from(source.expect("three fixture segments"));
        let payload: Either<_, Either<&[u8], _>> = if left {
            Either::Left(source)
        } else {
            Either::Right(Either::Right(source))
        };
        let expected = b"abcdefghi";
        let measured = payload.measure::<true>();
        let extent = payload.extent::<true>();
        assert_eq!(measured.0, expected.len());
        assert_eq!(extent.bytes().get(), measured.0);
        assert_eq!(extent.resident().get(), measured.1.resident);
        for start in [4, 7] {
            let offset = Offset::from_len(transfer::Len::try_new(start).expect("offset"));
            let mut cursor = payload.resume(offset).expect("retained suffix");
            let mut suffix = &expected[start..];
            for chunk in cursor.take_bytes(expected.len()) {
                suffix = suffix.strip_prefix(chunk.bytes()).expect("matching chunk");
            }
            assert!(suffix.is_empty());
        }
        assert_eq!(payload.measure::<true>(), measured);
    }
}
