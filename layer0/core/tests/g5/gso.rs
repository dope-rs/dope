use std::num::NonZero;

use dope_core::io::datagram::{GSO_LIMITS, payload::GsoBatch};
use o3::{
    base::{Either, Zero},
    buffer::write::{self, Sink as _},
};

#[test]
fn batch_publication() {
    let Some(limits) = GSO_LIMITS else {
        return;
    };
    let mut bytes = Vec::with_capacity(32);
    let pointer = bytes.as_ptr();
    let capacity = bytes.capacity();
    let mut batch = GsoBatch::<u8>::try_footer(limits, &mut bytes, 12, 1).expect("footer");
    let mut packet = batch.reserve(8, 0).expect("stale reservation");
    let mut out = packet.out();
    assert!(out.write_slice(b"stale").is_ok());
    write::Commit::commit(out);
    let mut empty = batch.reserve(8, 0).expect("empty reservation");
    write::Commit::commit(empty.out());
    assert_eq!(empty.try_publish(), Err(Zero));
    for body in [b"123456!!".as_slice(), b"ab!!"] {
        let mut packet = batch.reserve(8, 0).expect("segment reservation");
        let mut out = packet.out();
        assert_eq!(out.remaining(), body.len());
        assert!(out.write_slice(body).is_ok());
        write::Commit::commit(out);
        packet.try_publish().expect("segment");
    }
    assert!(batch.reserve(8, 0).is_none());
    let payload = batch.finish().expect("segments");
    let payload = payload.right::<[u8; 1]>().left::<[u8; 2]>();
    assert_eq!(payload.segment_size().map(NonZero::get), Some(8));
    assert_eq!(payload.packet_count().get(), 2);
    let (owner, segment) =
        payload.into_queue::<Either<Either<[u8; 1], write::raw::Footer<u8>>, [u8; 2]>>();
    assert!(segment.is_some());
    let Either::Left(Either::Right(owner)) = owner.into_inner() else {
        unreachable!("owner")
    };
    let bytes = owner.into_inner();
    assert_eq!(bytes.as_slice(), b"123456!!ab!!");
    assert_eq!(bytes.as_ptr(), pointer);
    assert_eq!(bytes.capacity(), capacity);
    drop(bytes);

    let mut bytes = Vec::with_capacity(8);
    let pointer = bytes.as_ptr();
    let empty = GsoBatch::<u8>::try_footer(limits, &mut bytes, 1, 1).expect("footer");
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
