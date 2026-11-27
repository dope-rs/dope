use std::{cell::Cell, num::NonZero};

use dope_net::link::egress::data;
use o3::{
    buffer::{hold, pool, write::consume},
    mem::credit::fair,
};

pub static A: &[u8] = b"a";
pub static B: &[u8] = b"bb";
pub static C: &[u8] = b"ccc";
pub static D: &[u8] = b"dddd";
pub static REJECTED: &[u8] = b"rejected";
pub const LANE: dope_net::link::egress::lane::Lane = dope_net::link::egress::lane::Lane::at(NonZero::<u32>::MIN);

pub struct Payload<'a> {
    pub bytes: &'a [u8],
    pub lengths: &'a Cell<Option<usize>>,
    pub charges: &'a Cell<Option<usize>>,
}

// SAFETY: Only observation counters change; the borrowed bytes, length, and charge remain fixed.
unsafe impl<'a: 'd, 'd> data::raw::Payload<'d> for Payload<'a> {
    type Position = ();
    type Cursor<'b>
        = &'b [u8]
    where
        Self: 'b;

    fn len(&self) -> usize {
        self.lengths
            .set(self.lengths.get().and_then(|count| count.checked_add(1)));
        self.bytes.len()
    }

    fn charge(&self) -> hold::Charge {
        self.charges
            .set(self.charges.get().and_then(|count| count.checked_add(1)));
        hold::Charge::from_owner(self.bytes.len(), 0)
    }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        // SAFETY: resume requires this offset to lie inside the unchanged
        // slice retained by the complete shared borrow.
        unsafe { self.bytes.get_unchecked(offset.get()..) }
    }
}

#[derive(Debug)]
pub enum Error {
    Empty,
    Extend(consume::Error),
}

pub trait Fill {
    fn try_cursor(&self, bytes: &[u8]) -> Result<pool::Cursor, Error>;
}

impl Fill for pool::Pool {
    fn try_cursor(&self, bytes: &[u8]) -> Result<pool::Cursor, Error> {
        let mut cursor = self.cursor().ok_or(Error::Empty)?;
        cursor.try_append(bytes).map_err(Error::Extend)?.commit();
        Ok(cursor)
    }
}

pub trait Expected {
    fn credit<const ENTRIES: u32, const RESIDENT: u32>(self, free: u32) -> dope_net::link::egress::Admission;

    fn capacity<const ENTRIES: u32, const RESIDENT: u32>(
        self,
        charge: dope_net::link::egress::Charge,
    ) -> dope_net::link::egress::Rejection;
}

impl Expected for dope_net::link::egress::lane::Lane {
    fn credit<const ENTRIES: u32, const RESIDENT: u32>(self, free: u32) -> dope_net::link::egress::Admission {
        let [axis, _] = fair::Axis::ALL;
        dope_net::link::egress::Admission::Credit {
            lane: self,
            requested: dope_net::link::egress::Credit::fixed::<ENTRIES, RESIDENT>(),
            cause: fair::Cause::Exhausted {
                axis,
                required: ENTRIES,
                available: free,
            },
        }
    }

    fn capacity<const ENTRIES: u32, const RESIDENT: u32>(
        self,
        charge: dope_net::link::egress::Charge,
    ) -> dope_net::link::egress::Rejection {
        dope_net::link::egress::Rejection::Capacity {
            charge,
            cause: dope_net::link::egress::Admission::Storage {
                lane: self,
                requested: dope_net::link::egress::Credit::fixed::<ENTRIES, RESIDENT>(),
                available: dope_net::link::egress::Entries::new(0),
            },
        }
    }
}
