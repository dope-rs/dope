use std::os::fd;

use crate::store::{change::Id, hash};
use o3::depot::map::keyed::{Cell, Homes, Probe};

#[derive(Clone, Copy)]
pub struct Row<K, S, O> {
    pub(crate) key: K,
    pub(crate) file: Id<S>,
    pub(crate) kind: O,
}

impl<K, S: Copy, O> Row<K, S, O> {
    pub fn new(file: Id<S>, key: K, kind: O) -> Self {
        Self { key, file, kind }
    }

    pub fn file(&self) -> Id<S> {
        self.file
    }
}

impl<K: Copy + Into<usize>, S, O> Cell for Row<K, S, O> {
    fn home(&self) -> u64 {
        hash(self.key.into())
    }
}

impl<K, S: Copy + Eq, O> Homes<1> for Row<K, S, O> {
    fn homes(&self) -> [u64; 1] {
        [hash(self.file.fd() as usize)]
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Echo<K>(pub(crate) K);

impl<K: Copy + Eq + Into<usize>, S, O> Probe<Row<K, S, O>> for Echo<K> {
    fn hash(self) -> u64 {
        hash(self.0.into())
    }
    fn same(self, item: &Row<K, S, O>) -> Option<&Row<K, S, O>> {
        (item.key == self.0).then_some(item)
    }
}

#[derive(Clone, Copy)]
pub(crate) struct Fd(pub(crate) fd::RawFd);

impl<K, S: Copy + Eq, O> Probe<Row<K, S, O>, 1> for Fd {
    fn hash(self) -> u64 {
        hash(self.0 as usize)
    }
    fn same(self, item: &Row<K, S, O>) -> Option<&Row<K, S, O>> {
        (item.file.fd() == self.0).then_some(item)
    }
}
