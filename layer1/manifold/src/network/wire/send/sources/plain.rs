use std::io;

use dope_core::io::transfer;

use crate::network::wire::send::{self, sources::Shape};

pub struct Plain<'a> {
    pub(in crate::network::wire::send) view: transfer::View<'a>,
}

impl<'a> Plain<'a> {
    pub(crate) fn proven(bytes: &'a [u8]) -> Self {
        Self {
            view: transfer::View::prefix(bytes),
        }
    }
}

impl<'a> Shape<'a> for Plain<'a> {
    type Cursor = &'a [u8];

    fn cursor(&self) -> Self::Cursor {
        self.view.as_slice()
    }

    fn write(
        cursor: &mut Self::Cursor,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize> {
        let bytes = *cursor;
        let offered = limit.into_raw().min(bytes.len());
        let written = writer.write(&bytes[..offered])?.min(offered);
        *cursor = &bytes[written..];
        Ok(written)
    }
}

impl<'a> send::Source<'a> for Plain<'a> {
    const VECTORED: bool = false;

    fn bytes(&self) -> transfer::Len {
        self.view.len()
    }
}
