use dope_manifold::{conn, worker};
use std::marker;

pub(super) struct Rows<K>(
    pub(super) conn::Rooms,
    pub(super) marker::PhantomData<fn(K)>,
);

impl<K: for<'d> conn::Kind<'d>> dope_test::Stock for Rows<K> {
    type Bed<'d>
        = conn::Bed<'d, K, worker::Zero>
    where
        Self: 'd;
}
