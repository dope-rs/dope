use crate::link::egress::data::{Contiguous, Payload};
use o3::{
    base::Either,
    buffer::{
        self,
        pool::{self, owners},
        resident,
        segments::scatter,
        storage::{self, inline},
    },
};
use std::convert::Infallible;

pub trait Sealed<'d> {}

impl<'d, const N: usize> Sealed<'d> for inline::Bytes<N, u16> {}
impl<'d, 'a: 'd> Sealed<'d> for &'a [u8] {}
impl<'d> Sealed<'d> for storage::Shared {}
impl<'d> Sealed<'d> for storage::Shared<resident::State<'d>> {}
impl<'d> Sealed<'d> for scatter::Backing<'d> {}
impl<'d, L> Sealed<'d> for pool::Cursor<L> where owners::Plain<L>: buffer::raw::Backing {}
impl<'d, B: Contiguous<'d>, K> Sealed<'d> for storage::Tagged<B, K> {}
impl<'d> Sealed<'d> for Infallible {}
impl<'source: 'd, 'd, I: Copy, R: Copy> Sealed<'d> for scatter::raw::Retained<'source, I, R> {}
impl<'d, A: Payload<'d>, B: Payload<'d>> Sealed<'d> for Either<A, B> {}
impl<'d, B: scatter::Stable, const N: usize> Sealed<'d> for scatter::Stripes<B, N> {}
impl<'d, L, S> Sealed<'d> for pool::Span<owners::Plain<L>, pool::Owned, S> where
    owners::Plain<L>: buffer::raw::Backing
{
}
impl<'d, const P: usize, const S: usize, const E: usize> Sealed<'d>
    for scatter::ChargedParts<'d, P, S, E>
{
}
