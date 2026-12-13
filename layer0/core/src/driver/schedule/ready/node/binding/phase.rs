use core::pin::Pin;
use o3::{
    depot::array,
    mem::{Lease, Return, lease::Open},
};

use crate::driver::schedule::ready::{
    self,
    node::{
        self,
        binding::{Bank, Index, Initial},
        pool, topology,
    },
};

#[pin_project::pin_project]
pub struct Phase<'pool, 'd, F, T, const N: usize> {
    bank: &'pool Bank<'d, N>,
    #[pin]
    rows: array::Phases<F, T, ready::NodeKey<'d>, N>,
}

pub struct Start<'a, 'pool, 'd, F, T, const N: usize> {
    bank: &'pool Bank<'d, N>,
    row: array::Fresh<'a, F, T, ready::NodeKey<'d>, N>,
}

pub trait Active<'d, F, T> {
    fn parts(&mut self) -> (Pin<&mut F>, node::Parent<'d>);
    fn complete(self, output: T);
}

struct Resumed<'a, 'pool, 'd, F, T, const N: usize> {
    pool: &'pool pool::Pool<'d, N>,
    row: array::Registered<'a, F, T, ready::NodeKey<'d>>,
    id: ready::Key<'d>,
}

impl<'pool, 'd, F, T, const N: usize> Phase<'pool, 'd, F, T, N> {
    pub fn new(bank: &'pool mut Bank<'d, N>) -> Self {
        Self::table(bank, array::Phases::default())
    }

    pub fn from_map<P>(
        bank: &'pool mut Bank<'d, N>,
        input: [P; N],
        make: impl FnMut(P) -> F,
    ) -> Self {
        Self::table(bank, array::Phases::from_map(input, make))
    }

    pub fn from_fn(bank: &'pool mut Bank<'d, N>, mut make: impl FnMut(Index<N>) -> F) -> Self {
        Self::table(bank, array::Phases::from_fn(|slot| make((&slot).into())))
    }

    fn table(
        bank: &'pool mut Bank<'d, N>,
        rows: array::Phases<F, T, ready::NodeKey<'d>, N>,
    ) -> Self {
        let () = Bank::<N>::VALID;
        Self { bank, rows }
    }

    pub fn try_push(&mut self, value: F) -> Result<(), F> {
        self.rows.try_push(value)
    }

    pub fn ready(&self) -> &'pool topology::Endpoint<'d, Index<N>> {
        &self.bank.ready
    }

    pub fn completed(self: Pin<&mut Self>) -> Option<array::Outputs<'_, F, T, N>> {
        self.project().rows.completed()
    }

    pub fn fresh(self: Pin<&mut Self>) -> Option<Start<'_, 'pool, 'd, F, T, N>> {
        let this = self.project();
        Some(Start {
            bank: this.bank,
            row: this.rows.fresh()?,
        })
    }

    pub fn resume(
        self: Pin<&mut Self>,
        wake: topology::Wake<'d, Index<N>>,
    ) -> Option<impl Active<'d, F, T>> {
        let this = self.project();
        let row = this.rows.registered(array::Vacancy::from(wake.local()))?;
        let id = wake.identify(row.key())?;
        Some(Resumed {
            pool: &this.bank.pool,
            row,
            id,
        })
    }

    pub fn cancel(self: Pin<&mut Self>) {
        let this = self.project();
        for (key, live) in this.rows.drain() {
            let claim = this.bank.pool.reclaim(key);
            live.discard();
            drop(claim);
        }
    }
}

impl<'d, F, T, const N: usize> Start<'_, '_, 'd, F, T, N> {
    pub fn try_bind(self, root: pool::Root<'d>) -> Result<impl Active<'d, F, T>, node::Error> {
        let child = self.bank.try_bind(root, self.row.position().into())?;
        Ok(Lease::open(Initial(self), child))
    }
}

impl<'d, F, T, const N: usize> Return for Initial<Start<'_, '_, 'd, F, T, N>> {
    type Item = ready::NodeKey<'d>;

    fn return_item(self, key: Self::Item) {
        self.0.row.pending(key);
    }
}

impl<'d, F, T, const N: usize> Active<'d, F, T>
    for Lease<Initial<Start<'_, '_, 'd, F, T, N>>, Open>
{
    fn parts(&mut self) -> (Pin<&mut F>, node::Parent<'d>) {
        let (Initial(start), key) = self.parts_mut();
        (start.row.pin(), start.bank.pool.waker(key.key()))
    }

    fn complete(self, output: T) {
        let (Initial(start), key) = self.into_parts();
        let claim = start.bank.pool.reclaim(key);
        start.row.complete(output);
        drop(claim);
    }
}

impl<'d, F, T, const N: usize> Active<'d, F, T> for Resumed<'_, '_, 'd, F, T, N> {
    fn parts(&mut self) -> (Pin<&mut F>, node::Parent<'d>) {
        (self.row.pin(), self.pool.waker(self.id))
    }

    fn complete(self, output: T) {
        let (key, job) = self.row.detach();
        let claim = self.pool.reclaim(key);
        job.complete(output);
        drop(claim);
    }
}
