use std::io;

use dope_core::io::transfer;
use o3::buffer::raw::Scatter;

pub(in crate::network::wire::send) mod plain;
mod vectored;

pub trait Shape<'a>: Sized {
    type Cursor: Copy + Scatter<'a>;

    fn cursor(&self) -> Self::Cursor;
    fn write(
        cursor: &mut Self::Cursor,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize>;
}
