use crate::wire::packet::header::widths;
use crate::wire::packet::{cid, kind};
use crate::{conn, wire::varint};

pub(crate) struct Fields<'wire> {
    pub(crate) version: u32,
    pub(crate) dcid: cid::Ref<'wire>,
    pub(crate) scid: cid::Ref<'wire>,
    pub(crate) token: Option<&'wire [u8]>,
    pub(crate) packet_number: widths::Encoding,
}

impl Fields<'_> {
    pub(crate) fn header_len<K: kind::Long>(&self, payload: u16) -> usize {
        let width = widths::Width::from_pn(self.packet_number).get();
        let token = match self.token {
            Some(bytes) => varint::VarInt::width(bytes.len()) + bytes.len(),
            None => 0,
        };
        let length = width + usize::from(payload) + conn::TAG_LEN;
        7 + self.dcid.len()
            + self.scid.len()
            + token
            + width
            + varint::VarInt::width(length).max(K::MIN_LENGTH_WIDTH.into_usize())
    }
}

mod raw {
    #![allow(unsafe_code)]

    use super::Fields;
    use crate::wire::packet::header::widths;
    use crate::wire::packet::{self, header, kind};
    use crate::{conn, wire::varint};
    use std::mem::MaybeUninit;

    impl Fields<'_> {
        /// # Safety
        /// The original fit admits this exact kind, fields and padded payload in a
        /// u16 packet, and out retains its complete header region.
        pub(crate) unsafe fn write<K: kind::Long, const RANGE: usize>(
            self,
            out: &mut [MaybeUninit<u8>],
            payload: u16,
        ) -> header::Layout<K> {
            let token = match self.token {
                Some(bytes) => varint::VarInt::from_u16(bytes.len() as u16).pack(),
                None => Default::default(),
            };
            let width = widths::Width::from_pn(self.packet_number);
            let length = width.get() + usize::from(payload) + conn::TAG_LEN;
            let length =
                varint::pack_minimum(varint::VarInt::from_u16(length as u16), K::MIN_LENGTH_WIDTH);
            let first = packet::FORM_LONG | packet::FIXED_BIT | K::TYPE | (width.get() as u8 - 1);
            let number = self.packet_number.number().get().to_be_bytes();
            let slices = [
                &[first][..],
                &self.version.to_be_bytes(),
                &[self.dcid.length().get()],
                self.dcid.into_slice(),
                &[self.scid.length().get()],
                self.scid.into_slice(),
                token.as_ref(),
                self.token.unwrap_or_default(),
                length.as_ref(),
                &number[8 - width.get()..],
            ];
            let mut pointer = out.as_mut_ptr().cast::<u8>();
            if RANGE != 0 {
                // SAFETY: the retained region contains the complete maximum header.
                pointer = unsafe { pointer.add(out.len()) };
            }
            let mut parts = slices.into_iter();
            let mut len = 0;
            while let Some(part) = if RANGE == 0 {
                parts.next()
            } else {
                parts.next_back()
            } {
                // SAFETY: every partial sum fits this same admitted header region.
                unsafe {
                    if RANGE != 0 {
                        pointer = pointer.sub(part.len());
                    }
                    pointer.copy_from_nonoverlapping(part.as_ptr(), part.len());
                    if RANGE == 0 {
                        pointer = pointer.add(part.len());
                    }
                }
                len += part.len();
            }
            header::Layout::new(self.packet_number, len - width.get())
        }
    }
}

const _: () = assert!(usize::BITS >= 64);
