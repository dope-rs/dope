use std::num::NonZero;
use dope_core::io::transfer;
use o3::{
    buffer,
    buffer::{Residency, bytes::bounded::Overflow, hold, pool, storage},
};

use dope_net::link::egress::data;
use super::NonEmpty;

/// Exact borrowed suffixes of a prefix/body payload.
pub struct Cursor<'a> {
    prefix: &'a [u8],
    body: &'a [u8],
}

const _: () = assert!(size_of::<Cursor<'static>>() == 4 * size_of::<usize>());

/// One immutable pooled prefix followed by its retained body.
pub struct Source<C> {
    prefix: pool::Cursor,
    body: C,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    Prefix(Overflow),
    Body(Overflow),
    Wire(Overflow),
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

impl<C: buffer::raw::Segment> Source<C> {
    pub fn try_new(prefix: pool::Cursor, body: C) -> Result<NonEmpty<Self>, Rejected<C>> {
        let geometry = (|| {
            let left = transfer::Len::try_new(prefix.len()).map_err(Error::Prefix)?;
            let right = transfer::Len::try_new(body.as_ref().len()).map_err(Error::Body)?;
            let wire = left.checked_add(right).map_err(Error::Wire)?;
            let wire = transfer::NonZero::try_from(wire).map_err(Error::Empty)?;
            let left =
                dope_net::link::egress::Resident::try_from(prefix.resident()).map_err(Error::PrefixResident)?;
            let right = dope_net::link::egress::Resident::try_from(body.resident()).map_err(Error::BodyResident)?;
            let resident = left.checked_add(right).map_err(Error::Resident)?;
            Ok((wire, resident))
        })();
        match geometry {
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

// SAFETY: both slices retain exact suffixes of the validated prefix/body owner.
unsafe impl<'a> buffer::raw::Scatter<'a> for Cursor<'a> {
    fn remaining(&self) -> usize {
        self.prefix.len() + self.body.len()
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
unsafe impl<'d, C: buffer::raw::Segment> data::raw::Payload<'d> for Source<C> {
    type Position = ();
    type Cursor<'a>
        = Cursor<'a>
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.prefix.len() + self.body.as_ref().len()
    }

    fn charge(&self) -> hold::Charge {
        let body = hold::Charge::from_split(self.body.resident());
        let logical = if body.owners == 0 {
            0
        } else {
            self.body.as_ref().len()
        };
        hold::Charge::from_commit(
            self.prefix.len() + logical,
            self.prefix.resident() + body.resident_bytes,
            1 + body.owners,
        )
    }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        // SAFETY: resume places this offset strictly below the validated total
        // length, so the selected prefix or body suffix is in range and nonempty.
        match offset.split_at(self.prefix.len()) {
            data::Split::Before(offset) => Cursor {
                prefix: unsafe { self.prefix.as_ref().get_unchecked(offset.get()..) },
                body: self.body.as_ref(),
            },
            data::Split::After(offset) => Cursor {
                prefix: &[],
                body: unsafe { self.body.as_ref().get_unchecked(offset.get()..) },
            },
        }
    }
}
