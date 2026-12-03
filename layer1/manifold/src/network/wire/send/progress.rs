use std::io;

use crate::network::wire::send;
use dope_core::io::transfer;
use o3::buffer::{self, segments::scatter};

/// The original source cursor and its admitted byte total.
pub struct Input<'a, I: send::Source<'a>> {
    pub(super) cursor: I::Cursor,
    pub(super) total: transfer::Len,
}

impl<'a, I: send::Source<'a>> Input<'a, I> {
    pub fn is_empty(&self) -> bool {
        buffer::raw::Scatter::remaining(&self.cursor) == 0
    }

    pub fn remaining(&self) -> usize {
        buffer::raw::Scatter::remaining(&self.cursor)
    }

    pub fn take(&mut self, limit: usize) -> impl Iterator<Item = buffer::raw::Chunk<'a>> + '_ {
        scatter::Take::new(&mut self.cursor, limit)
    }

    pub(crate) fn consumed(&self) -> transfer::Len {
        send::raw::credit(self.total, buffer::raw::Scatter::remaining(&self.cursor))
    }

    pub fn write_to(
        &mut self,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize> {
        I::write(&mut self.cursor, limit, writer)
    }
}
