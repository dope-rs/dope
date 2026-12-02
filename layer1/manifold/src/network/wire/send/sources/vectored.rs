use std::io;

use dope_core::io::{socket::msg, transfer};
use o3::{
    buffer::{raw::Chunks as _, segments::scatter},
    depot::array,
};

use crate::network::wire::send::{self, sources::Shape};

impl<'a, const N: usize> Shape<'a> for msg::Vectored<'a, N> {
    type Cursor = msg::raw::Cursor<'a>;

    fn cursor(&self) -> Self::Cursor {
        self.chunks()
    }

    fn write(
        cursor: &mut Self::Cursor,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize> {
        let mut trial = *cursor;
        let mut chunks = scatter::Take::<_>::new(&mut trial, limit.into_raw());
        let offered = chunks.len();
        let mut slices = array::Vec::<io::IoSlice<'_>, N>::new();
        while let Some(slot) = slices.vacancy() {
            let Some(chunk) = chunks.next() else {
                break;
            };
            slot.insert(io::IoSlice::new(chunk.bytes()));
        }
        let written = writer.write_vectored(slices.as_slice())?;
        if written >= offered {
            *cursor = trial;
            return Ok(offered);
        }
        for _ in scatter::Take::<_>::new(cursor, written) {}
        Ok(written)
    }
}

impl<'a, const N: usize> send::Source<'a> for msg::Vectored<'a, N> {
    const VECTORED: bool = true;

    fn bytes(&self) -> transfer::Len {
        self.bytes()
    }
}
