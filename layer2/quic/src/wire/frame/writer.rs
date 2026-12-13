use o3::buffer::{
    self,
    write::{self, Sink, consume},
};
use std::borrow::BorrowMut;

pub(crate) trait Writer:
    write::raw::Pad + Sink<Error = consume::Error> + AsRef<[u8]>
{
    fn write<const N: usize>(&mut self, parts: [&[u8]; N]) {
        if self.write_slices(parts).is_err() {
            unreachable!("frame")
        }
    }

    fn pad(&mut self, count: usize) {
        if self.try_pad(super::TYPE_PADDING, count).is_err() {
            unreachable!("padding")
        }
    }
}

impl<const TAG: usize, T> Writer for write::raw::Spare<'_, TAG, T> {}

impl<L: BorrowMut<N>, N: buffer::raw::Length> Writer for write::raw::Slice<'_, L, N> {}
