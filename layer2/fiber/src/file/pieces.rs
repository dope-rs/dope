use crate::{ask, file};
use dope_manifold::{
    desk::{self, disk},
    io,
};
use std::marker;

/// a question whose bytes come from `K` slices
pub struct Pieces<'n, T, P, const K: usize>([&'n [u8]; K], marker::PhantomData<(T, P)>);

impl<'n, T, P, const K: usize> Pieces<'n, T, P, K> {
    pub(super) const fn new(all: [&'n [u8]; K]) -> Self {
        Self(all, marker::PhantomData)
    }
}

impl<T, P, E: From<desk::Miss>, const K: usize> ask::Note<E> for Pieces<'_, T, P, K> {
    fn note(&self, _: usize, sheet: &mut io::Space<'_, io::Apart>) -> Result<Option<usize>, E> {
        for bytes in self.0 {
            sheet.put(bytes).map_err(|_stall| desk::Miss::Long)?;
        }
        Ok(None)
    }
}

impl<T, P, const K: usize, const JOBS: usize, const PAGE: usize> ask::Shape<file::Jobs<JOBS, PAGE>>
    for Pieces<'_, T, P, K>
where
    T: file::Given,
    P: ask::Up<file::Jobs<JOBS, PAGE>, Self, file::Fault>,
{
    type Up = P;
    type View<'l> = T;
    type Owned = T;
    type Error = file::Fault;

    fn view(reply: disk::Reply, _: &[u8]) -> Result<T, file::Fault> {
        Ok(T::take(reply)?)
    }

    fn to_owned(value: T) -> Result<T, file::Fault> {
        Ok(value)
    }
}
