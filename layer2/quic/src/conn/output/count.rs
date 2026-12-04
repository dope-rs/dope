use std::mem;

use o3::depot::array;

use crate::conn;

/// Number of control or stream carriers in one packet plan.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct Count(u16);

impl Count {
    pub(in crate::conn::output) const ZERO: Self = Self(0);

    pub(in crate::conn::output) const fn new<const N: usize>(len: array::Len<N>) -> Self {
        const { assert!(N <= conn::MAX_FRAMES_PER_PACKET) };
        Self(len.get() as u16)
    }

    pub(in crate::conn::output) fn limit(value: usize) -> Self {
        Self(value.min(conn::MAX_FRAMES_PER_PACKET) as u16)
    }

    /// Both counts come from one emission under its shared frame limit.
    pub(in crate::conn::output) fn streams<const N: usize>(
        recovery: array::Len<N>,
        fresh: &[[u8; 4]],
    ) -> Self {
        const { assert!(N + conn::MAX_FRAMES_PER_PACKET <= u16::MAX as usize) };
        Self(recovery.get() as u16 + fresh.len() as u16)
    }

    pub const fn get(self) -> u16 {
        self.0
    }
}

const _: () = {
    assert!(conn::MAX_FRAMES_PER_PACKET <= u16::MAX as usize);
    assert!(mem::size_of::<Count>() == 2);
};
