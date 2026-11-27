use o3::buffer::pool::borrowed;
use std::slice;

use crate::proto::datagram::{self, batch};

#[must_use = "a writable batch owns every packet until encoding is complete"]
pub struct Writable<'pool, const N: usize, const SUFFIX: usize = 0> {
    packets: [borrowed::Slice<'pool>; N],
}

impl<'pool, const N: usize, const SUFFIX: usize> Writable<'pool, N, SUFFIX> {
    pub(super) const fn new(packets: [borrowed::Slice<'pool>; N]) -> Self {
        Self { packets }
    }

    pub fn prefixes_mut(&mut self) -> [&mut [u8]; N] {
        self.packets.each_mut().map(|packet| {
            let bytes = packet.as_mut_slice();
            // SAFETY: this Source admitted SUFFIX within every original slice.
            unsafe { slice::from_raw_parts_mut(bytes.as_mut_ptr(), bytes.len() - SUFFIX) }
        })
    }

    pub fn suffixes_mut(&mut self) -> [&mut [u8; SUFFIX]; N] {
        self.packets.each_mut().map(|packet| {
            let bytes = packet.as_mut_slice();
            // SAFETY: Source retains this exact suffix in the same exclusive slice.
            unsafe {
                &mut *bytes
                    .as_mut_ptr()
                    .add(bytes.len() - SUFFIX)
                    .cast::<[u8; SUFFIX]>()
            }
        })
    }

    pub fn finish(self) -> batch::Pending<'pool, N> {
        batch::Pending::new(self.packets.map(|lease| datagram::Packet { lease }))
    }
}
