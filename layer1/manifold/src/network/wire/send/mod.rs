use crate::network::wire::send::progress::Input;
use dope_core::io::socket::msg;
use dope_core::io::transfer;
use o3::buffer;
use o3::mem::slot;
use std::{io, marker::PhantomData};

pub mod progress;
pub mod raw;
pub mod reclaim;

pub struct Identity<W>(PhantomData<fn(W) -> W>);

impl Identity<super::Identity> {
    pub(super) const PLAIN: Self = Self(PhantomData);
}

pub trait Consume: Store {}

pub struct Complete<'a, S> {
    store: &'a mut S,
    sent: transfer::Len,
    left: Option<transfer::NonZero>,
}

impl<'a, S> Complete<'a, S> {
    /// # Safety
    /// The matching flight submitted this store's exact unchanged output.
    /// For direct sends the store is empty and the count belongs to the input.
    pub(in crate::network) unsafe fn new(
        store: &'a mut S,
        sent: transfer::Len,
        left: Option<transfer::NonZero>,
    ) -> Self {
        Self { store, sent, left }
    }

    pub fn into_parts(self) -> (&'a mut S, transfer::Len, Option<transfer::NonZero>) {
        (self.store, self.sent, self.left)
    }
}

pub trait Store: Sized {
    fn view(&self) -> transfer::View<'_>;
    fn output(&mut self) -> Option<transfer::View<'_, true>> {
        self.view().nonempty()
    }
    fn release(storage: slot::Occupied<'_, Self>) -> Availability;
    fn consume(done: Complete<'_, Self>) -> &mut Self {
        done.store
    }
}

impl Store for () {
    fn view(&self) -> transfer::View<'_> {
        transfer::View::prefix(&[])
    }
    fn release(_: slot::Occupied<'_, Self>) -> Availability {
        Availability::Unchanged
    }
}

pub trait Source<'a>: raw::Payload<'a> + Sized {
    type Cursor: Copy + buffer::raw::Scatter<'a>;

    fn span(&self) -> Option<transfer::View<'a, true>> {
        None
    }

    fn input(&self) -> Input<'a, Self>;
    fn write(
        cursor: &mut Self::Cursor,
        limit: transfer::Len,
        writer: &mut impl io::Write,
    ) -> io::Result<usize>;
}

impl<'a, const NONEMPTY: bool> Source<'a> for transfer::View<'a, NONEMPTY> {
    type Cursor = &'a [u8];

    fn span(&self) -> Option<transfer::View<'a, true>> {
        if NONEMPTY { self.nonempty() } else { None }
    }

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
    type Cursor = msg::raw::Cursor<'a, N>;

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
        cursor.write(limit, writer).map(transfer::Len::into_raw)
    }
}

#[must_use]
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    Unchanged = 0,
    Released = 1 << 1,
}
