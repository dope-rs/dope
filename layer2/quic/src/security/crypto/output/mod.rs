pub(crate) mod raw {
    #![allow(unsafe_code)]

    use crate::security::{
        crypto::{self, op},
        qkdf::origin,
    };
    use crate::wire::packet::{self, header, kind};
    use std::slice;

    /// # Safety
    /// The original packet owner retains this layout and its disjoint initialized ranges.
    pub(crate) unsafe fn seal<K: kind::Kind>(
        key: &crypto::Key<K, origin::Local, op::Seal>,
        bytes: &mut [u8],
        layout: &header::Layout<K>,
        start: usize,
        end: usize,
    ) -> Result<[u8; packet::TAG_LEN], crypto::Error> {
        let offset = start + layout.pn_offset();
        let head_end = offset + header::widths::Width::from_pn(layout.encoding()).get();
        let pointer = bytes.as_mut_ptr();
        // SAFETY: the same owner admitted these disjoint initialized regions.
        unsafe {
            key.seal(
                layout.number(),
                slice::from_raw_parts(pointer.add(start), head_end - start),
                slice::from_raw_parts_mut(pointer.add(head_end), end - head_end),
            )
        }
    }

    /// # Safety
    /// The same key sealed this packet; its tag initializes the sample and auth names its PN.
    pub(crate) unsafe fn mask<K: kind::Kind, A>(
        key: &crypto::Key<K, origin::Local, op::Seal>,
        bytes: &mut [u8],
        layout: &header::Layout<K>,
        start: usize,
        auth: A,
    ) -> Result<op::Protected<A>, crypto::Error> {
        let offset = start + layout.pn_offset();
        let width = header::widths::Width::from_pn(layout.encoding()).get();
        let pointer = bytes.as_mut_ptr();
        // SAFETY: the initialized sample, first byte and number are disjoint.
        unsafe {
            let sample = &*pointer
                .add(offset + header::SAMPLE_OFFSET)
                .cast::<[u8; header::SAMPLE_LEN]>();
            let number = slice::from_raw_parts_mut(pointer.add(offset), width);
            key.mask(sample, &mut *pointer.add(start), number)?;
        }
        Ok(op::Protected::new(auth))
    }
}
