use o3::{alloc, buffer::write::Sink};

use crate::wire::packet::{header, kind};

/// An encoded header whose bytes can only be extended until admission.
pub(crate) struct Prefix<P> {
    out: P,
    start: usize,
    layout: header::Layout<kind::OneRtt>,
}

impl<P> Prefix<P> {
    pub(crate) fn new(out: P, layout: header::Layout<kind::OneRtt>, start: usize) -> Self {
        Self { out, layout, start }
    }

    pub(crate) fn layout(&self) -> &header::Layout<kind::OneRtt> {
        &self.layout
    }

    pub(crate) fn into_parts(self) -> (P, header::Layout<kind::OneRtt>, usize) {
        (self.out, self.layout, self.start)
    }
}

impl Prefix<&mut Vec<u8>> {
    pub(crate) fn storage_len(&self) -> usize {
        self.out.len()
    }
}

impl AsRef<[u8]> for Prefix<&mut Vec<u8>> {
    fn as_ref(&self) -> &[u8] {
        &self.out[self.start..]
    }
}

impl Sink for Prefix<&mut Vec<u8>> {
    type Error = alloc::Error;

    fn write_slice(&mut self, bytes: &[u8]) -> Result<(), Self::Error> {
        self.out.write_slice(bytes)
    }

    fn write_slices<const N: usize>(&mut self, slices: [&[u8]; N]) -> Result<(), Self::Error> {
        self.out.write_slices(slices)
    }
}

const _: () = {
    assert!(size_of::<Prefix<&'static mut Vec<u8>>>() == 4 * size_of::<usize>());
    assert!(
        size_of::<Option<Prefix<&'static mut Vec<u8>>>>()
            == size_of::<Prefix<&'static mut Vec<u8>>>()
    );
};
