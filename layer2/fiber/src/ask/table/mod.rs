use crate::ask;
use std::marker;

pub(crate) mod asks;
pub(crate) mod places;
pub(crate) mod slots;

/// the ports of a worker, and the places of a fiber at each
pub struct Table<W: ask::Places>(pub(in crate::ask) W::Slots, marker::PhantomData<fn(W) -> W>);

impl<W: ask::Places> Table<W> {
    pub(crate) fn new<'d, H>(host: &H) -> Self
    where
        W: ask::Asks<'d, H>,
    {
        const { assert!(size_of::<W>() <= u16::MAX as usize) }
        Self(W::slots(host, 0), marker::PhantomData)
    }
}
