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

const _: [(); size_of::<Group<0>>()] = [(); 0];
