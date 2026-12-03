use crate::network::wire::send::progress::Input;
use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::io::socket::msg;
use dope_core::{driver::retained::flight, io::transfer};
use o3::mem::slot;
use o3::{buffer, buffer::segments::scatter, depot::array};
use std::io;

pub mod progress;
pub mod raw;
pub mod reclaim;

pub trait Consume: Store {
    fn consume_max(&mut self, max: transfer::Len);
}

pub trait Store: Sized {
    fn as_slice(&self) -> &[u8];
    fn release(storage: slot::Occupied<'_, Self>) -> Availability;
}

impl Store for () {
    fn as_slice(&self) -> &[u8] {
        &[]
    }
    fn release(_: slot::Occupied<'_, Self>) -> Availability {
        Availability::Unchanged
    }
}

#[derive(Clone, Copy, Default)]
pub struct Empty;

pub trait Source<'a>: raw::Payload<'a> + Sized {
    type Cursor: Copy + buffer::raw::Scatter<'a>;

    fn input(&self) -> Input<'a, Self>;
    fn write(
        cursor: &mut Self::Cursor,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize>;
}

impl<'a> Source<'a> for transfer::View<'a> {
    type Cursor = &'a [u8];

    fn input(&self) -> Input<'a, Self> {
        let (cursor, total) = self.into_parts();
        Input { cursor, total }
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

impl<'a, const N: usize> Source<'a> for msg::Vectored<'a, N> {
    type Cursor = msg::raw::Cursor<'a>;

    fn input(&self) -> Input<'a, Self> {
        Input {
            cursor: buffer::raw::Chunks::chunks(self),
            total: self.bytes(),
        }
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

#[must_use]
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    Unchanged = 0,
    Released = 1 << 1,
}

pub struct Submitted<'d> {
    pub bytes: transfer::NonZero,
    pub flight: flight::Flight<'d, kind::Send>,
}
