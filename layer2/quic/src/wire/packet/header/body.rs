use crate::wire::packet::{self, encode, header, kind, long};
use header::widths::Width;
use std::num::NonZero;

/// An encoded header retaining the exact body used to determine its wire length.
pub(crate) struct Body<'header, 'body, K: kind::Kind> {
    header: header::Ref<'header, K>,
    body: &'body [u8],
}

impl<'header, 'body, K: kind::Kind> Body<'header, 'body, K> {
    /// Long payloads fit VarInt; short headers are bounded by the CID and PN widths.
    pub(crate) fn wire_len(&self) -> NonZero<usize> {
        let width = Width::from_pn(self.header.layout.encoding());
        let body = header::Payload::new(self.body.len(), width).get();
        NonZero::<usize>::MIN.saturating_add(self.header.bytes.len() + body + packet::TAG_LEN - 1)
    }
}

impl<'header, 'body, K: kind::Long> Body<'header, 'body, K> {
    pub(crate) fn try_new(
        fields: long::Fields<'_>,
        out: &'header mut Vec<u8>,
        body: &'body [u8],
    ) -> Result<Self, encode::Error> {
        let header = fields.try_header(out, body.len())?;
        Ok(Self { header, body })
    }
}

const _: () = {
    assert!(size_of::<Body<'static, 'static, kind::Initial>>() == 6 * size_of::<usize>());
};

pub(crate) mod raw {
    #![allow(unsafe_code)]

    use super::Body;
    use crate::security::{crypto, qkdf::origin};
    use crate::wire::{
        frame,
        packet::{self, header, kind},
    };
    use o3::buffer::write;

    /// # Safety
    /// The original fit admitted this immutable source, prefix and tag in this empty suffix.
    pub(crate) unsafe fn seal<K: kind::Long, A>(
        key: &crypto::Key<K, origin::Local, crypto::op::Seal>,
        out: &mut write::Spare<'_>,
        encoded: &Body<'_, '_, K>,
        prefix: &[u8],
        auth: A,
    ) -> Result<crypto::op::Protected<A>, crypto::Error> {
        let start = prefix.len();
        let head = encoded.header.bytes;
        let layout = &encoded.header.layout;
        let body = encoded.body;
        let width = header::widths::Width::from_pn(layout.encoding());
        let padding = header::Payload::padding(body.len(), width);
        let end = start + head.len() + body.len() + padding;
        // SAFETY: fit retained prefix, this header/body, sample padding and tag;
        // the immutable scratch sources are disjoint from this original suffix.
        unsafe {
            let (len, spare) = out.spare_parts();
            let target = spare.as_mut_ptr().cast::<u8>();
            target.copy_from_nonoverlapping(prefix.as_ptr(), start);
            target
                .add(start)
                .copy_from_nonoverlapping(head.as_ptr(), head.len());
            target
                .add(start + head.len())
                .copy_from_nonoverlapping(body.as_ptr(), body.len());
            if padding != 0 {
                target
                    .add(start + head.len() + body.len())
                    .write_bytes(frame::TYPE_PADDING, padding);
            }
            *len += end as u32;
        }
        // SAFETY: the same source establishes every initialized header/body subrange.
        let tag =
            unsafe { crypto::output::raw::seal(key, out.as_mut_slice(), layout, start, end) }?;
        // SAFETY: the admitted tag immediately follows that exact payload.
        unsafe {
            let (len, spare) = out.spare_parts();
            spare
                .as_mut_ptr()
                .cast::<[u8; packet::TAG_LEN]>()
                .write(tag);
            *len += packet::TAG_LEN as u32;
            crypto::output::raw::mask(key, out.as_mut_slice(), layout, start, auth)
        }
    }
}
