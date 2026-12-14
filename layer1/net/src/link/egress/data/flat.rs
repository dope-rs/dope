use o3::buffer::{
    self, Residency,
    pool::{self, owners},
    resident,
    segments::scatter,
    storage::{self, inline},
};

pub trait Flat<'d>: AsRef<[u8]> + Residency {}

impl<'d, const N: usize> Flat<'d> for inline::Bytes<N, u16> {}
impl<'d, 'a: 'd> Flat<'d> for &'a [u8] {}

impl<'d> Flat<'d> for storage::Shared {}

impl<'d> Flat<'d> for storage::Shared<resident::State<'d>> {}

impl<'d> Flat<'d> for scatter::Backing<'d> {}

impl<'d, L> Flat<'d> for pool::Cursor<L> where owners::Plain<L>: buffer::raw::Backing {}

impl<'d, L, S> Flat<'d> for pool::Span<owners::Plain<L>, pool::Owned, S> where
    owners::Plain<L>: buffer::raw::Backing
{
}

impl<'d, B: Flat<'d>, K> Flat<'d> for storage::Tagged<B, K> {}
