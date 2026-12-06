use dope_core::io::transfer;
use dope_net::link::egress;
use o3::{
    buffer,
    buffer::{Residency, hold, pool, storage},
};
use std::num::NonZero;

use crate::network::conn::egress::{
    NonEmpty,
    pair::{Error, Rejected},
};
use dope_net::link::egress::data;

/// Exact borrowed suffixes of a prefix/body payload.
pub struct Cursor<'a, C> {
    prefix: &'a [u8],
    body: C,
}

const _: () = assert!(size_of::<Cursor<'static, &'static [u8]>>() == 4 * size_of::<usize>());

/// One immutable pooled prefix followed by its retained body.
pub struct Source<C> {
    prefix: pool::Cursor,
    body: C,
}

impl<C> Source<C> {
    fn geometry<'d>(prefix: &pool::Cursor, body: &C) -> Result<egress::Geometry, Error>
    where
        C: data::raw::Payload<'d>,
    {
        let left = transfer::Len::try_new(prefix.len()).map_err(Error::Prefix)?;
        let right = transfer::Len::try_new(body.len()).map_err(Error::Body)?;
        let wire = left.checked_add(right).map_err(Error::Wire)?;
        let wire = transfer::NonZero::try_from(wire).map_err(Error::Empty)?;
        let left = egress::Resident::try_from(prefix.resident()).map_err(Error::PrefixResident)?;
        let right = egress::Resident::try_from(body.retained()).map_err(Error::BodyResident)?;
        let resident = left.checked_add(right).map_err(Error::Resident)?;
        Ok(egress::Geometry::new(wire, resident))
    }

    pub fn try_new<'d>(prefix: pool::Cursor, body: C) -> Result<NonEmpty<Self>, Rejected<C>>
    where
        C: data::raw::Payload<'d>,
    {
        match Self::geometry(&prefix, &body) {
            Ok(geometry) => Ok(NonEmpty::new(Self { prefix, body }, geometry)),
            Err(cause) => Err(Rejected {
                parts: (prefix, body),
                cause,
            }),
        }
    }

    pub fn into_parts(self) -> (pool::Cursor, C) {
        (self.prefix, self.body)
    }
}

const _: () = {
    assert!(
        size_of::<Source<storage::Shared>>()
            == size_of::<pool::Cursor>() + size_of::<storage::Shared>()
    );
    assert!(
        size_of::<NonEmpty<Source<storage::Shared>>>() == size_of::<Source<storage::Shared>>() + 8
    );
};

// SAFETY: the prefix and body cursor retain exact suffixes of the same owner.
unsafe impl<'a, C: buffer::raw::Scatter<'a>> buffer::raw::Scatter<'a> for Cursor<'a, C> {
    fn remaining(&self) -> usize {
        self.prefix.len() + self.body.remaining()
    }

    unsafe fn advance<const MAX: usize>(
        &mut self,
        cap: NonZero<usize>,
    ) -> buffer::raw::Chunk<'a, MAX> {
        if let Some(child) = NonZero::new(self.prefix.len()) {
            // SAFETY: child is the prefix's exact remaining length; the smaller
            // cap preserves the caller's MAX bound and the prefix borrow.
            unsafe { buffer::raw::Scatter::advance(&mut self.prefix, cap.min(child)) }
        } else {
            // SAFETY: the empty prefix leaves all admitted bytes in the body.
            unsafe { buffer::raw::Scatter::advance(&mut self.body, cap) }
        }
    }
}

// SAFETY: the pooled prefix and sealed body fix bytes and charge; cursors
// traverse their exact concatenation. Construction checks both byte sums,
// and the prefix retains one nonzero-capacity pool slot even when empty.
unsafe impl<'d, C: data::raw::Payload<'d>> data::raw::Payload<'d> for Source<C> {
    type Position = C::Position;
    type Cursor<'a>
        = Cursor<'a, C::Cursor<'a>>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.prefix.len() + self.body.len()
    }

    fn charge(&self) -> hold::Charge {
        let body = self.body.charge();
        hold::Charge::from_commit(
            self.prefix.len() + body.logical_bytes,
            self.prefix.resident() + body.resident_bytes,
            1 + body.owners,
        )
    }

    fn retained(&self) -> usize {
        self.prefix.resident() + self.body.retained()
    }

    unsafe fn resume(
        &self,
        position: &mut Self::Position,
        offset: data::Offset,
    ) -> Self::Cursor<'_> {
        let (prefix, offset) = match offset.split_at(self.prefix.len()) {
            data::Split::Before(offset) => {
                // SAFETY: Before places the offset within this unchanged prefix.
                let suffix = unsafe { self.prefix.as_ref().get_unchecked(offset.get()..) };
                (suffix, data::Offset::ZERO)
            }
            data::Split::After(offset) => (&[][..], offset),
        };
        Cursor {
            prefix,
            // SAFETY: the admitted offset starts this body's suffix; zero also admits an empty body.
            body: unsafe { self.body.resume(position, offset) },
        }
    }
}
