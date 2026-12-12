use std::{marker::PhantomData, num::NonZero};

use dope_core::io::transfer;
use o3::{
    base::num::bounded,
    buffer::{self, resident, storage::provided, write::consume::scope::Error},
};

use crate::network::wire::{
    self,
    receive::{self, Chunk, mode::Disabled, scoped::Pending},
};

/// An exclusive loan of one admitted, contiguous head.
pub struct Head<'s, 'w, 'd: 'w, W: wire::Spec + 'w, P: resident::Payer + 'w> {
    chunk: &'s mut Chunk<'w, 'd, W, provided::raw::Paid<P>, Disabled>,
    len: transfer::NonZero,
    budget: &'s resident::Budget<'d, P>,
    pending: Pending<'s>,
}

impl<'s, 'w, 'd, W: wire::Spec + 'w, P: resident::Payer + 'w> Head<'s, 'w, 'd, W, P> {
    pub fn try_new(
        chunk: &'s mut Chunk<'w, 'd, W, provided::raw::Paid<P>, Disabled>,
        budget: &'s resident::Budget<'d, P>,
    ) -> Result<Option<Self>, Error> {
        use receive::raw::Cursor as _;
        Ok(chunk.head_len()?.map(|len| Self {
            chunk,
            len,
            budget,
            pending: Pending(PhantomData),
        }))
    }

    pub fn input(&self) -> &Chunk<'w, 'd, W, provided::raw::Paid<P>, Disabled> {
        self.chunk
    }

    pub const fn budget(&self) -> &'s resident::Budget<'d, P> {
        self.budget
    }

    pub fn defer(self) -> Pending<'s> {
        self.pending
    }

    pub fn settle(next: Option<Self>) -> Result<(), Pending<'s>> {
        next.map_or(Ok(()), |head| Err(head.defer()))
    }

    pub fn finish(self) -> Result<Option<Self>, Error> {
        use receive::raw::Cursor as _;
        Ok(self.chunk.successor()?.map(|len| Self { len, ..self }))
    }

    pub fn consume_max(self, count: usize) -> Result<Option<Self>, Error> {
        let len = self.len.into_nonzero().get() as usize;
        if count >= len {
            return self.finish();
        }
        let Some(used) = NonZero::new(count) else {
            return Ok(Some(self));
        };
        // SAFETY: both positive counts fit the admitted length of this unchanged head.
        let (prefix, left) = unsafe {
            let used = NonZero::new_unchecked(used.get() as u32);
            (
                buffer::raw::Input::from(&mut *self.chunk)
                    .prefix::<{ transfer::MAX_BYTES as u32 }>(0, used),
                bounded::raw::NonZeroU32::<1, { transfer::MAX_BYTES as u32 }>::from_proven(
                    NonZero::new_unchecked((len - count) as u32),
                ),
            )
        };
        prefix.commit();
        Ok(Some(Self {
            len: transfer::NonZero::from_bound(left),
            ..self
        }))
    }
}
