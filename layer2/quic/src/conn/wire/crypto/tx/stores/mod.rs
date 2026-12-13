use crate::conn;
use o3::{base::num::Generation, depot::arena::slab::external};
use std::num::NonZero;

pub(in crate::conn) mod table;

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(in crate::conn) struct Key(NonZero<u64>);

enum Flight {}

impl Key {
    fn delivery(self) -> external::Key<Generation, Flight> {
        let index = u32::from(self.0.get() as u16) - 1;
        let epoch = Generation::from_raw((self.0.get() >> 16) as u32);
        external::Key::new(index, epoch)
    }
}

pub(super) struct Acknowledged {
    pub(in crate::conn::wire::crypto::tx) epoch: conn::Epoch,
    pub(in crate::conn::wire::crypto::tx) reclaim: Option<u64>,
}
