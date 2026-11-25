use std::{marker, mem, num};

use dope_core::driver::schedule::ready;
use o3::alloc;

use dope_net::link::egress::create;
use crate::network::connection::egress::credit::wait::store::Record;
use crate::network::connection::egress::credit::wait::tree;

#[repr(transparent)]
pub(in crate::network::connection::egress::credit::wait) struct Bound<'d, R> {
    pub(in crate::network::connection::egress::credit::wait::store) len: num::NonZero<u32>,
    lifetime: marker::PhantomData<(ready::Retained<'d>, R)>,
}

impl<'d, R> Bound<'d, R> {
    pub(in crate::network::connection::egress::credit::wait::store) fn try_new(
        lanes: dope_net::link::egress::lane::LaneCount,
    ) -> Result<Self, create::WaitLayout> {
        let stride = Self::stride();
        let Some(bytes) = stride.checked_mul(lanes.count().get()) else {
            return Err(create::WaitLayout::Product { lanes, stride });
        };
        let len = lanes.position();
        let maximum = isize::MAX as usize;
        if bytes > maximum {
            return Err(create::WaitLayout::Limit {
                lanes,
                size: bytes,
                maximum,
            });
        }
        Ok(Self {
            len,
            lifetime: marker::PhantomData,
        })
    }

    pub(in crate::network::connection::egress::credit::wait::store) const fn stride() -> usize {
        mem::size_of::<R>() + mem::size_of::<tree::Node>()
    }
}

// SAFETY: construction bounds the exact nonzero allocation size; the record
// and node alignment and disjointness are proved at the store owner.
unsafe impl<'d> alloc::raw::Shape for Bound<'d, Record<'d>> {
    type Root = Record<'d>;
    type Tail = tree::Node;
    type Extra = ();
    type Last = ();

    fn len(&self) -> usize {
        self.len.get() as usize
    }
}
