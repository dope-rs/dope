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
    pub fn more<R, const MAX: u32>(
        self,
        input: buffer::raw::Input<&mut R, scope::Prefix<MAX>>,
    ) -> Result<(), Failure>
    where
        R: buffer::raw::Consume,
    {
        let left = input.left();
        match self.0 {
            Bound::Buffered(limit) if left >= limit.get() as usize => {
                return Err(Failure::ParseCapacity);
            }
            Bound::Direct if left != 0 => return Err(Failure::ParseCapacity),
            Bound::Buffered(_) | Bound::Direct => {}
        }
        input.commit();
        Ok(())
    }
}

const _: () = assert!(size_of::<Limit>() == size_of::<num::NonZero<u32>>());
