use crate::network::wire::send::progress::Input;
use dope_core::io::socket::msg;
use dope_core::io::transfer;
use o3::buffer::{self, segments::scatter};
use o3::mem::slot;
use std::marker::PhantomData;

pub mod progress;
pub mod reclaim;

pub struct Identity<W>(PhantomData<fn(W) -> W>);

impl Identity<super::Identity> {
    pub(super) const PLAIN: Self = Self(PhantomData);
}

pub trait Consume: Store {}

#[derive(Debug)]
pub struct Excess;

pub trait Store: Sized {
    fn view(&self) -> transfer::View<'_>;
    fn output(&mut self) -> Option<transfer::View<'_, true>> {
        self.view().nonempty()
    }
    fn release(storage: slot::Occupied<'_, Self>) -> Availability;
    fn try_advance(&mut self, sent: transfer::Len, limit: transfer::Len) -> Result<(), Excess> {
        limit.checked_sub(sent).ok_or(Excess)?;
        Ok(())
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

pub trait Source<'a>: msg::Payload<'a> + Sized {
    type Cursor: scatter::Stream<'a>;

    fn span(&self) -> Option<transfer::View<'a, true>> {
        None
    }

    fn input(&self) -> Input<'a, Self>;
}

impl<'a, const NONEMPTY: bool> Source<'a> for transfer::View<'a, NONEMPTY> {
    type Cursor = &'a [u8];

    fn span(&self) -> Option<transfer::View<'a, true>> {
        if NONEMPTY { self.nonempty() } else { None }
    }

    fn input(&self) -> Input<'a, Self> {
        Input {
            cursor: self.into_prefix().into(),
        }
    }
}

impl<'a, const N: usize> Source<'a> for msg::Vectored<'a, N> {
    type Cursor = scatter::VectorCursor<'a, N>;

    fn input(&self) -> Input<'a, Self> {
        Input {
            cursor: buffer::raw::Chunks::chunks(self).into(),
        }
    }
}

#[must_use]
#[repr(u8)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Availability {
    Unchanged = 0,
    Released = 1 << 1,
}
