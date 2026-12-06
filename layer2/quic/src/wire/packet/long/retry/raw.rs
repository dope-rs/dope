use crate::wire::packet::{
    cid,
    long::retry::{Fault, INTEGRITY_TAG_LEN, Key, Ref, Suffix, Verified},
};
use o3::buffer;
use o3::buffer::bytes::bounded::{self, Value};
use o3::buffer::write::Sink as _;
use std::ptr;
use subtle::ConstantTimeEq as _;

// SAFETY: AsMut lends the same initialized suffix; the slice cannot resize or replace it.
unsafe impl buffer::raw::Mutable for Suffix {}

/// # Safety
/// start selects the completed nonempty packet in this fully initialized allocation.
pub(crate) unsafe fn suffix(storage: Value<Vec<u8>>, start: usize) -> Value<Suffix> {
    let suffix = Suffix {
        storage: storage.into_inner(),
        start,
    };
    // SAFETY: this suffix is no longer than the same admitted Value prefix.
    Value::from_raw(unsafe { bounded::raw::Input::new(suffix) })
}

// SAFETY: shared access preserves the original retained allocation and suffix extent.
unsafe impl buffer::raw::Source for Suffix {}

pub(super) fn bytes(suffix: &Suffix) -> &[u8] {
    // SAFETY: both constructors establish this start; append and prepend preserve it.
    unsafe { suffix.storage.get_unchecked(suffix.start..) }
}

pub(super) fn bytes_mut(suffix: &mut Suffix) -> &mut [u8] {
    // SAFETY: the same initialized suffix is held exclusively and cannot be resized through this borrow.
    unsafe { suffix.storage.get_unchecked_mut(suffix.start..) }
}

pub(super) fn verify<'wire, 'storage>(
    retry: Ref<'wire>,
    odcid: cid::Ref<'_>,
    out: &'storage mut Vec<u8>,
) -> Result<Option<Verified<'wire, 'storage>>, Fault> {
    let wire = retry.packet.bytes();
    // SAFETY: Retry admission placed the final tag after both CIDs in this same packet.
    let (header, tag) = unsafe { wire.split_at_unchecked(wire.len() - INTEGRITY_TAG_LEN) };
    let total = 1 + odcid.len() + header.len();
    out.write_slices([&[odcid.length().get()], odcid.into_slice(), header])
        .map_err(|error| Fault::Allocation {
            error,
            requested: total,
        })?;
    let key = Key::try_new().map_err(Fault::Crypto)?;
    let want = key.tag_from_aad(out).map_err(Fault::Crypto)?;
    if !bool::from(tag.ct_eq(&want[..])) {
        out.clear();
        return Ok(None);
    }
    // SAFETY: the tag admission places the second CID end at or before the end of the header.
    let token = unsafe { header.get_unchecked(retry.packet.end()..) };
    let size = token.len();
    // SAFETY: token is a suffix of the header written above, disjoint from this exclusive vector.
    unsafe { ptr::copy_nonoverlapping(token.as_ptr(), out.as_mut_ptr(), size) };
    out.truncate(size);
    Ok(Some(Verified {
        scid: retry.scid(),
        token: out.as_slice(),
    }))
}
