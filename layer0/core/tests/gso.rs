use std::num::NonZero;

use dope_core::io::datagram::{
    GSO_LIMITS, GsoError, Shape,
    payload::{GsoBatch, Payload},
};
use o3::{
    base::{Either, Zero},
    buffer::write::{self, Sink as _},
    mem::Rejected,
};

#[test]
fn payload_length() -> Result<(), GsoError> {
    let Some(limits) = GSO_LIMITS else {
        return Ok(());
    };
    let size = NonZero::<u16>::MIN.saturating_add(999);
    let bytes = vec![0; 2_000];
    let pointer = bytes.as_ptr();
    let payload = Payload::try_gso(bytes, size).map_err(Rejected::discard)?;
    let payload = payload.right::<[u8; 1]>().left::<[u8; 2]>();
    assert_eq!(payload.segment_size(), Some(size));
    assert_eq!(payload.packet_count().get(), 2);
    let (owner, segment) = payload.into_queue::<Either<Either<[u8; 1], Vec<u8>>, [u8; 2]>>();
    assert!(segment.is_some());
    let Either::Left(Either::Right(bytes)) = owner.into_inner() else {
        unreachable!("owner")
    };
    assert_eq!(bytes.as_ptr(), pointer);
    assert!(matches!(
        Payload::try_gso(Vec::<u8>::new(), size).map_err(Rejected::discard),
        Err(GsoError::Shape(Shape::Segments {
            actual: 0,
            minimum: 2,
            maximum,
        })) if maximum == limits.capacity().count()
    ));
    Ok(())
}

#[test]
fn batch_publication() {
    let Some(limits) = GSO_LIMITS else {
        return;
    };
    let mut bytes = Vec::with_capacity(32);
    let pointer = bytes.as_ptr();
    let capacity = bytes.capacity();
    let mut batch = GsoBatch::new(limits, &mut bytes, 12);
    let mut packet = batch.reserve(8, 0).expect("stale reservation");
    let mut out = packet.out();
    assert!(out.write_slice(b"stale").is_ok());
    write::Commit::commit(out);
    let mut empty = batch.reserve(8, 0).expect("empty reservation");
    write::Commit::commit(empty.out());
    assert_eq!(empty.try_publish(), Err(Zero));
    for body in [b"123456!!".as_slice(), b"ab!!"] {
        let mut packet = batch.reserve(8, 0).expect("segment reservation");
        assert_eq!(packet.capacity(), body.len());
        let mut out = packet.out();
        assert!(out.write_slice(body).is_ok());
        write::Commit::commit(out);
        packet.try_publish().expect("segment");
    }
    assert!(batch.reserve(8, 0).is_none());
    let payload = batch.finish().expect("segments");
    assert_eq!(payload.segment_size().map(NonZero::get), Some(8));
    assert_eq!(payload.packet_count().get(), 2);
    let bytes = payload.into_payload().into_inner();
    assert_eq!(bytes.as_slice(), b"123456!!ab!!");
    assert_eq!(bytes.as_ptr(), pointer);
    assert_eq!(bytes.capacity(), capacity);
    drop(bytes);

    let mut bytes = Vec::with_capacity(8);
    let pointer = bytes.as_ptr();
    let empty =
        GsoBatch::<write::raw::Entries<u8>>::try_footer(limits, &mut bytes, 1, 1).expect("footer");
    let mut recycled = empty.finish().err().expect("empty");
    let mut batch = GsoBatch::try_footer(limits, &mut recycled, 1, 1).expect("reuse");
    let mut packet = batch.reserve(1, 0).expect("reservation");
    let mut out = packet.out();
    out.write_byte(b'x').expect("write");
    write::Commit::commit(out);
    packet.try_publish().expect("packet");
    batch.try_record(7_u8).expect("peer");
    let payload = batch.finish().expect("publish");
    let (owner, segment) = payload.into_queue::<write::raw::Footer<u8>>();
    assert!(segment.is_none());
    let owner = owner.into_inner();
    assert_eq!(owner.as_ref().as_ptr(), pointer);
    assert!(owner.records().eq([7]));
}
