use dope::limit;
use dope_manifold::{conn, worker};
use std::marker;

pub(super) struct Rows<K> {
    pub(super) rooms: conn::Rooms,
    /// bytes that the worker may lend
    pub(super) pool: u64,
    pub(super) house: limit::House,
    pub(super) kind: marker::PhantomData<fn(K)>,
}

impl<K: for<'d> conn::Kind<'d>> dope_test::Stock for Rows<K> {
    type Bed<'d>
        = conn::Bed<'d, K, worker::Zero>
    where
        Self: 'd;

    fn purse(&self) -> limit::Purse {
        limit::Purse {
            pool: self.pool,
            house: self.house,
            ..().purse()
        }
    }
}
