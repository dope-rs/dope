use crate::wire::{frame::ack::ranges, varint::VarInt};
use std::{iter::Copied, slice};

/// ACK range traversal supported by frame encoding.
#[doc(hidden)]
pub trait Storage {
    type Iter<'a>: Iterator<Item = (VarInt, VarInt)>
    where
        Self: 'a;
    fn iter(&self) -> Self::Iter<'_>;
}

impl Storage for Vec<(VarInt, VarInt)> {
    type Iter<'a> = Copied<slice::Iter<'a, (VarInt, VarInt)>>;

    fn iter(&self) -> Self::Iter<'_> {
        <[(VarInt, VarInt)]>::iter(self.as_slice()).copied()
    }
}

impl Storage for &[(VarInt, VarInt)] {
    type Iter<'a>
        = Copied<slice::Iter<'a, (VarInt, VarInt)>>
    where
        Self: 'a;

    fn iter(&self) -> Self::Iter<'_> {
        <[(VarInt, VarInt)]>::iter(self).copied()
    }
}

impl<'wire> Storage for ranges::Set<'wire> {
    type Iter<'a>
        = Self
    where
        Self: 'a;

    fn iter(&self) -> Self::Iter<'_> {
        self.clone()
    }
}
