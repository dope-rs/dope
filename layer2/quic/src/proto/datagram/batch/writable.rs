use o3::buffer::pool::borrowed;

use crate::proto::datagram::{self, batch};

#[must_use = "a writable batch owns every packet until encoding is complete"]
pub struct Writable<'pool, const N: usize, const SUFFIX: usize = 0> {
    pub(super) packets: [borrowed::Slice<'pool, SUFFIX>; N],
}

impl<'pool, const N: usize, const SUFFIX: usize> Writable<'pool, N, SUFFIX> {
    pub fn prefixes_mut(&mut self) -> [&mut [u8]; N] {
        self.packets.each_mut().map(|lease| lease.split_mut().0)
    }

    pub fn suffixes_mut(&mut self) -> [&mut [u8; SUFFIX]; N] {
        self.packets.each_mut().map(|lease| lease.split_mut().1)
    }

    pub fn finish(self) -> batch::Pending<'pool, N> {
        batch::Pending::new(self.packets.map(|lease| datagram::Packet {
            lease: lease.into_whole(),
        }))
    }
}
