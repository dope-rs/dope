use std::io;

use crate::network::wire::send;
use dope_core::io::transfer;
use o3::buffer::{self, segments::scatter};

/// The original source cursor and its admitted byte total.
pub struct Input<'a, I: send::Source<'a>> {
    pub(super) cursor: scatter::Progress<I::Cursor>,
}

impl<'a, I: send::Source<'a>> Input<'a, I> {
    pub fn is_empty(&self) -> bool {
        self.cursor.remaining() == 0
    }

    pub fn remaining(&self) -> usize {
        self.cursor.remaining()
    }

    pub fn take(&mut self, limit: usize) -> impl Iterator<Item = buffer::raw::Chunk<'a>> + '_ {
        self.cursor.take(limit)
    }

    pub fn write_to(
        &mut self,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize> {
        self.cursor.write(limit.into(), writer)
    }
}
