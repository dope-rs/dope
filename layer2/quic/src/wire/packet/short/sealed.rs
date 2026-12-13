use crate::wire::frame;
use crate::wire::packet::header::widths;
use crate::wire::packet::{self, cid, header, kind};
use o3::buffer;
use std::num::NonZero;

pub(crate) struct Unsealed<'wire, P> {
    prefix: P,
    dcid: cid::Ref<'wire>,
    encoding: widths::Encoding,
    phase: bool,
}

impl<'wire, P> Unsealed<'wire, P> {
    pub(crate) const fn new(
        prefix: P,
        dcid: cid::Ref<'wire>,
        encoding: widths::Encoding,
        phase: bool,
    ) -> Self {
        Self {
            prefix,
            dcid,
            encoding,
            phase,
        }
    }

    pub(crate) fn layout(&self) -> header::Layout<kind::OneRtt> {
        header::Layout::new(
            self.encoding,
            NonZero::<usize>::MIN.saturating_add(self.dcid.len()),
        )
    }
}

impl<P: buffer::raw::Source> Unsealed<'_, P> {
    pub(crate) fn len(&self) -> usize {
        self.prefix.as_ref().len() + 1 + self.dcid.len() + usize::from(self.encoding.len())
    }

    pub(crate) fn write(self, target: &mut impl frame::Writer) {
        let width = self.encoding.len();
        let first = packet::FIXED_BIT | (u8::from(self.phase) << 2) | (width - 1);
        let number = self.encoding.number().get().to_be_bytes();
        let parts = [
            self.prefix.as_ref(),
            &[first],
            self.dcid.into_slice(),
            &number[8 - usize::from(width)..],
        ];
        target.write(parts);
    }
}
