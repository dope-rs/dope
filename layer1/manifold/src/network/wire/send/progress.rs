use std::io;

use crate::network::wire::send;
use dope_core::io::transfer;
use o3::buffer::{
    raw::{Chunk, Scatter as _},
    segments::scatter,
};

/// The original source cursor and its admitted byte total.
pub struct Input<'a, I: send::Source<'a>> {
    cursor: <I as send::sources::Shape<'a>>::Cursor,
    total: transfer::Len,
}

impl<'a, I: send::Source<'a>> Input<'a, I> {
    pub fn new(input: &I) -> Self {
        let total = input.bytes();
        Self {
            cursor: input.cursor(),
            total,
        }
    }

    pub fn is_empty(&self) -> bool {
        self.cursor.remaining() == 0
    }

    pub fn remaining(&self) -> usize {
        self.cursor.remaining()
    }

    pub fn take(&mut self, limit: usize) -> impl Iterator<Item = Chunk<'a>> + '_ {
        scatter::Take::new(&mut self.cursor, limit)
    }

    pub(crate) fn consumed(&self) -> transfer::Len {
        send::raw::credit(self.total, self.cursor.remaining())
    }

    pub fn write_to(
        &mut self,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize> {
        I::write(&mut self.cursor, limit, writer)
    }
}
