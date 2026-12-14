use crate::link::egress::data::{Flat, Payload};
use o3::{base::Either, buffer::segments::scatter};
use std::convert::Infallible;

pub trait Sealed<'d> {}

impl<'d, T: Flat<'d>> Sealed<'d> for T {}
impl<'d> Sealed<'d> for Infallible {}
impl<'source: 'd, 'd, I: Copy, R: Copy> Sealed<'d> for scatter::raw::Retained<'source, I, R> {}
impl<'d, A: Payload<'d>, B: Payload<'d>> Sealed<'d> for Either<A, B> {}
impl<'d, B: scatter::Stable, const N: usize> Sealed<'d> for scatter::Stripes<B, N> {}
impl<'d, const P: usize, const S: usize, const E: usize> Sealed<'d>
    for scatter::ChargedParts<'d, P, S, E>
{
}
