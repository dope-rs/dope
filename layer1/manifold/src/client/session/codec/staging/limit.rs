use std::num;

use o3::buffer::{self, write::consume::scope};

use crate::app::receive::Failure;

/// Exact parser staging bound selected by its validated policy.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Limit(pub(in crate::client::session) Bound);

#[derive(Clone, Copy)]
pub(in crate::client::session) enum Bound {
    Direct,
    Buffered(num::NonZero<u32>),
}

impl Limit {
    pub(in crate::client::session) fn check(self, left: usize) -> Result<(), Failure> {
        match self.0 {
            Bound::Buffered(limit) if left < limit.get() as usize => Ok(()),
            Bound::Direct if left == 0 => Ok(()),
            _ => Err(Failure::ParseCapacity),
        }
    }

    pub fn more<R, const MAX: u32>(
        self,
        input: buffer::raw::Input<&mut R, scope::Prefix<MAX>>,
    ) -> Result<(), Failure>
    where
        R: buffer::raw::Consume,
    {
        self.check(input.left())?;
        input.commit();
        Ok(())
    }
}

const _: () = assert!(size_of::<Limit>() == size_of::<num::NonZero<u32>>());
