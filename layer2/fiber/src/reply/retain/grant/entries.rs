//! Registration capacity ownership.

use std::mem::size_of;

/// Command entries followed by one distinct terminal entry.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(in crate::reply) struct Group<const N: usize>(());

impl<const N: usize> Group<N> {
    pub(in crate::reply) const VALUE: Self = {
        assert!(N < usize::MAX);
        Self(())
    };

    pub(in crate::reply) const fn get(self) -> usize {
        N + 1
    }
}

#[derive(Clone, Copy)]
pub(in crate::reply) struct Entries(u32);

impl Entries {
    pub(in crate::reply) const EMPTY: Self = Self(0);

    /// Admits the entry units this exact amount carries.
    pub(in crate::reply) fn admit<const N: usize>(self, amount: Group<N>) -> Self {
        Self(self.0 + amount.get() as u32)
    }

    /// Releases the entry units this exact amount carries.
    pub(in crate::reply) fn release<const N: usize>(self, amount: Group<N>) -> Self {
        Self(self.0 - amount.get() as u32)
    }

    pub(in crate::reply) const fn get(self) -> usize {
        self.0 as usize
    }
}

const _: [(); size_of::<Group<0>>()] = [(); 0];
