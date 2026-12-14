use dope_sys::io::reactor::Full;
use o3::depot::{capacity::Limit, queue::ring};

use crate::store::done::{Entry, Queue, Vacancy};

pub(crate) struct Batch<'a, E, const N: usize>(ring::raw::Batch<'a, Entry<E>, N>);

impl<'a, E, const N: usize> Batch<'a, E, N> {
    pub(crate) fn try_new(queue: &'a mut Queue<E>, limit: Limit<N>) -> Result<Self, Full> {
        ring::raw::Batch::try_new(&mut queue.pending, limit)
            .map(Self)
            .map_err(|_full| Full)
    }

    pub(crate) fn vacant(&mut self) -> Option<Vacancy<'_, E>> {
        self.0.vacant().map(Vacancy)
    }
}
