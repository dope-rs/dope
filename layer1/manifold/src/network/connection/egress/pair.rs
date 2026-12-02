use std::num::NonZero;
use dope_core::io::transfer;
use o3::{
    buffer,
    base::num::bounded::Overflow,
    buffer::{Residency, bytes::bounded, hold, pool, storage},
};

use dope_net::link::egress::data;
use super::NonEmpty;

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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Prefix(Overflow<{ bounded::MAX as u32 }>),
    Body(Overflow<{ bounded::MAX as u32 }>),
    Wire(Overflow<{ bounded::MAX as u32 }>),
    Empty(storage::Zero),
    PrefixResident(dope_net::link::egress::ResidentOut),
    BodyResident(dope_net::link::egress::ResidentOut),
    Resident(dope_net::link::egress::Overflow<dope_net::link::egress::Resident>),
}

/// Initial validation retains both owners and the exact failing component.
pub struct Rejected<C> {
    prefix: pool::Cursor,
    body: C,
    cause: Error,
}

impl<C> Rejected<C> {
    pub fn into_parts(self) -> (pool::Cursor, C, Error) {
        (self.prefix, self.body, self.cause)
    }
}

impl<C> Source<C> {
    fn geometry<'d>(
        prefix: &pool::Cursor, body: &C,
    ) -> Result<(transfer::NonZero, dope_net::link::egress::Resident), Error>
    where C: data::raw::Payload<'d>,
    {
        let left = transfer::Len::try_new(prefix.len()).map_err(Error::Prefix)?;
        let right = transfer::Len::try_new(body.len()).map_err(Error::Body)?;
        let wire = left.checked_add(right).map_err(Error::Wire)?;
        let wire = transfer::NonZero::try_from(wire).map_err(Error::Empty)?;
        let left =
            dope_net::link::egress::Resident::try_from(prefix.resident()).map_err(Error::PrefixResident)?;
        let right = dope_net::link::egress::Resident::try_from(body.resident_bytes()).map_err(Error::BodyResident)?;
        let resident = left.checked_add(right).map_err(Error::Resident)?;
        Ok((wire, resident))
    }

    pub fn try_new<'d>(prefix: pool::Cursor, body: C) -> Result<NonEmpty<Self>, Rejected<C>>
    where C: data::raw::Payload<'d>,
    {
        match Self::geometry(&prefix, &body) {
            Ok((wire, resident)) => Ok(NonEmpty::new(Self { prefix, body }, wire, resident)),
            Err(cause) => Err(Rejected {
                prefix,
                body,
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

    fn resident_bytes(&self) -> usize {
        self.prefix.resident() + self.body.resident_bytes()
    }

    unsafe fn resume(&self, position: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        // SAFETY: resume places this offset strictly below the validated total
        // length, so the selected prefix or body suffix is in range and nonempty.
        match offset.split_at(self.prefix.len()) {
            data::Split::Before(offset) => Cursor {
                prefix: unsafe { self.prefix.as_ref().get_unchecked(offset.get()..) },
                // SAFETY: zero begins this unchanged body, including an empty body.
                body: unsafe { self.body.resume(position, data::Offset::ZERO) },
            },
            data::Split::After(offset) => Cursor {
                prefix: &[],
                body: unsafe { self.body.resume(position, offset) },
            },
        }
    }
}
