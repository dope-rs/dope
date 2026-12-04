use std::{mem, num::NonZero};

use dope_core::io::datagram::{
    GSO_LIMITS, GsoError, Shape,
    raw::{GsoBatch, Payload},
};
use o3::buffer::write::{self, Sink as _};

#[test]
fn payload_length() -> Result<(), GsoError> {
    let Some(limits) = GSO_LIMITS else {
        return Ok(());
    };
    let size = NonZero::<u16>::MIN.saturating_add(999);
    let bytes = vec![0; 2_000];
    let pointer = bytes.as_ptr();
    let payload = match Payload::try_gso(bytes, size) {
        Ok(payload) => payload,
        Err(rejected) => return Err(rejected.into_parts().1),
    };
    assert_eq!(payload.into_payload().as_ref().as_ptr(), pointer);
    assert!(matches!(
        Payload::try_gso(Vec::<u8>::new(), size).err().map(|error| error.into_parts().1),
        Some(GsoError::Shape(Shape::Segments {
            actual: 0,
            minimum: 2,
            maximum,
        })) if maximum == limits.capacity().count()
    ));
    Ok(())
}

#[test]
fn unpublished_segments() -> Result<(), &'static str> {
    let Some(limits) = GSO_LIMITS else {
        return Ok(());
    };
    let mut bytes = Vec::with_capacity(32);
    let pointer = bytes.as_ptr();
    let capacity = bytes.capacity();
    let mut batch = GsoBatch::new(limits, &mut bytes);
    let mut packet = batch.reserve(8, 0).ok_or("reservation")?;
    let mut out = packet.out();
    assert!(out.write_slice(b"stale").is_ok());
    write::Commit::commit(out);
    mem::forget(packet);
    assert_eq!(batch.len(), 0);

    for body in [b"123456!!".as_slice(), b"ab!!"] {
        let mut packet = batch.reserve(8, 0).ok_or("reservation")?;
        let mut out = packet.out();
        assert!(out.write_slice(body).is_ok());
        write::Commit::commit(out);
        // SAFETY: each nonempty literal was fully written and committed in this reservation.
        unsafe { packet.publish() };
    }
    assert!(batch.reserve(8, 0).is_none());
    let payload = match batch.finish() {
        Ok(payload) => payload,
        _ => return Err("segments"),
    };
    assert_eq!(payload.segment_size().map(NonZero::get), Some(8));
    assert_eq!(payload.packet_count().get(), 2);
    let bytes = payload.into_payload().into_inner();
    assert_eq!(bytes.as_slice(), b"123456!!ab!!");
    assert_eq!(bytes.as_ptr(), pointer);
    assert_eq!(bytes.capacity(), capacity);
    Ok(())
}
