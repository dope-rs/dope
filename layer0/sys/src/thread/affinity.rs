use std::iter;

use libc::c_ulong;
use o3::depot::{self, array, index::Initialized};

/// A logical CPU observed in the calling thread's affinity mask.
///
/// Native discovery produces these values, so carrying a `Cpu` preserves
/// the discovery proof through process layout and thread binding.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[repr(transparent)]
pub struct Cpu(u16);

impl Cpu {
    pub const fn raw(self) -> u16 {
        self.0
    }
}

impl From<Cpu> for u64 {
    fn from(cpu: Cpu) -> Self {
        u64::from(cpu.0)
    }
}

pub struct Cpus<const N: usize> {
    mask: [c_ulong; N],
    first: array::Index<N>,
    last: array::Index<N>,
    remaining: u16,
}

impl<const N: usize> Cpus<N> {
    pub fn new<const LAST: usize>(
        observed: depot::raw::Proof<[c_ulong; N], Initialized<Self>>,
    ) -> Self {
        let mask = observed.into_inner();
        let active = array::Vacancy::<N>::at::<LAST>().commit().prefix(&mask);
        let count = active.iter().map(|word| word.count_ones()).sum::<u32>();
        Self {
            mask,
            first: array::Index::at::<0>(),
            last: array::Index::at::<LAST>(),
            remaining: count as u16,
        }
    }

    fn pop<const BACK: bool>(
        cursor: &mut array::Index<N>,
        mask: &mut [c_ulong; N],
        left: &mut u16,
    ) -> Option<Cpu> {
        if *left == 0 {
            return None;
        }
        let mut word = cursor.get_mut(mask);
        if *word == 0 {
            let mut index = cursor.index() as u8;
            *cursor = loop {
                index = index.wrapping_add_signed(if BACK { -1 } else { 1 });
                let slot = array::Index::mask(index);
                word = slot.get_mut(mask);
                if *word != 0 {
                    break slot;
                }
            };
        }
        let bit = if BACK {
            c_ulong::BITS - 1 - word.leading_zeros()
        } else {
            word.trailing_zeros()
        };
        *word ^= 1 << bit;
        *left -= 1;
        let cpu = cursor.index() * c_ulong::BITS as usize + bit as usize;
        Some(Cpu(cpu as u16))
    }
}

impl<const N: usize> Iterator for Cpus<N> {
    type Item = Cpu;

    fn next(&mut self) -> Option<Cpu> {
        Self::pop::<false>(&mut self.first, &mut self.mask, &mut self.remaining)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = usize::from(self.remaining);
        (len, Some(len))
    }
}

impl<const N: usize> DoubleEndedIterator for Cpus<N> {
    fn next_back(&mut self) -> Option<Cpu> {
        Self::pop::<true>(&mut self.last, &mut self.mask, &mut self.remaining)
    }
}

impl<const N: usize> ExactSizeIterator for Cpus<N> {}
impl<const N: usize> iter::FusedIterator for Cpus<N> {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    DiscoveryUnsupported,
    BindingUnsupported { cpu: Cpu },
    BindingRange { cpu: Cpu, maximum: u16 },
    Current(crate::Errno),
    Bind { cpu: Cpu, fault: crate::Errno },
}
