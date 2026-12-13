use std::num::NonZero;

use crate::conn;
use crate::wire::packet::header::widths;
use crate::wire::packet::{self, cid, header, kind};
use crate::wire::{frame::Writer as _, varint};
use o3::buffer::write;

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

    pub(crate) fn write<K: kind::Long, const RANGE: usize>(
        self,
        out: &mut write::raw::Slice<'_, &mut usize>,
        prefix: &[u8],
        payload: u16,
    ) -> (header::Layout<K>, usize) {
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
        let body = self.token.unwrap_or_default();
        let offset = NonZero::<usize>::MIN.saturating_add(
            6 + self.dcid.len()
                + self.scid.len()
                + token.as_ref().len()
                + body.len()
                + length.as_ref().len(),
        );
        let gap = if RANGE == 0 {
            0
        } else {
            out.remaining() - prefix.len() - offset.get() - width.get()
        };
        out.write([
            &[0; 3][..gap],
            prefix,
            &[first][..],
            &self.version.to_be_bytes(),
            &[self.dcid.length().get()],
            self.dcid.into_slice(),
            &[self.scid.length().get()],
            self.scid.into_slice(),
            token.as_ref(),
            body,
            length.as_ref(),
            &number[8 - width.get()..],
        ]);
        (header::Layout::new(self.packet_number, offset), gap)
    }
}
