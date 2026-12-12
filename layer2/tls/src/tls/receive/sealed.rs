use crate::{Pooled, error};
use o3::base::num::bounded::Usize;
use o3::mem::{Rejected, slot};
use std::{mem, ops::ControlFlow};

use dope::core::io::transfer;
use dope::manifold::network::wire::receive;
use o3::buffer::write::consume::scope;
use o3::buffer::{
    self,
    bytes::bounded,
    hold,
    hold::limits,
    resident,
    storage::{self, provided},
    write::consume::{self, Consume},
};

/// Authenticated plaintext in its original pooled and provided owners.
pub struct Retained<'w, 'd, A: provided::raw::Bill = provided::raw::Open> {
    staged: Option<bounded::Value<Pooled<'w>>>,
    plain: Option<crate::Shared<'d, A>>,
    remaining: transfer::Len,
}

impl<'w, 'd: 'w> receive::Source<'w, 'd> for Retained<'w, 'd> {
    type Billed<A: provided::raw::Bill + 'w> = Retained<'w, 'd, A>;

    fn bill<A: provided::raw::Bill + 'w, G>(self, guard: G) -> (Self::Billed<A>, G) {
        (
            Retained {
                staged: self.staged,
                plain: self.plain.map(<crate::Shared<'d>>::bill),
                remaining: self.remaining,
            },
            guard,
        )
    }
}

impl<A: provided::raw::Bill> transfer::Length for Retained<'_, '_, A> {
    fn len(&self) -> transfer::Len {
        self.remaining
    }
}

impl<A: provided::raw::Bill> AsRef<[u8]> for Retained<'_, '_, A> {
    fn as_ref(&self) -> &[u8] {
        if let Some(staged) = &self.staged {
            staged.as_ref()
        } else {
            self.plain.as_ref().map_or(&[], AsRef::as_ref)
        }
    }
}

// SAFETY: staged then plain expose their admitted heads; consumption keeps the same suffix.
unsafe impl<'d, A: provided::raw::Bill> receive::raw::Cursor<'d> for Retained<'_, 'd, A> {
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        Ok(self
            .staged
            .as_ref()
            .map_or(self.remaining, transfer::Length::len)
            .nonzero())
    }

    fn successor(&mut self) -> Result<Option<transfer::NonZero>, scope::Error> {
        if self.staged.is_none() {
            return Ok(None);
        }
        self.staged = None;
        self.remaining = self
            .plain
            .as_ref()
            .map_or(transfer::Len::ZERO, transfer::Length::len);
        Ok(self.remaining.nonzero())
    }
}

const _: () = assert!(
    mem::size_of::<Retained<'_, '_>>()
        <= mem::size_of::<Option<Pooled<'_>>>()
            + mem::size_of::<Option<crate::Shared<'_>>>()
            + mem::size_of::<usize>()
);

impl<'w, 'd> Retained<'w, 'd> {
    pub(in crate::tls) fn from_plain(plain: crate::Shared<'d>) -> Option<Self> {
        let len = transfer::Length::len(&plain);
        (!len.is_zero()).then_some(Self {
            staged: None,
            plain: Some(plain),
            remaining: len,
        })
    }

    pub(in crate::tls) fn try_staged(
        staged: Pooled<'w>,
        plain: crate::Shared<'d>,
    ) -> Result<Self, error::Error> {
        let body = transfer::Length::len(&plain);
        let plain = (!body.is_zero()).then_some(plain);
        let stage = Usize::<{ transfer::MAX_BYTES }>::ZERO
            .try_add(staged.as_ref().len())
            .map_err(error::Error::Staged)?;
        let total = if plain.is_some() {
            stage
                .try_add(body.into_raw())
                .map_err(error::Error::Retained)?
        } else {
            stage
        };
        // SAFETY: stage admitted this immutable owner's exact length.
        let staged = bounded::Value::from_raw(unsafe { bounded::raw::Input::new(staged) });
        Ok(Self {
            staged: Some(staged),
            plain,
            remaining: transfer::Len::from_count(total),
        })
    }
}

impl<A: provided::raw::Bill> Retained<'_, '_, A> {
    /// `used` is the exact byte count consumed from this cursor's head.
    unsafe fn advance(&mut self, used: usize) {
        use o3::base::num::bounded;
        let left = self.remaining.into_raw() - used;
        // SAFETY: the consumed head prefix fit the admitted total, so left also fits MAX_BYTES.
        self.remaining =
            transfer::Len::from(unsafe { bounded::raw::U32::from_proven(left as u32) });
        if self
            .staged
            .as_ref()
            .is_some_and(|chunk| chunk.as_ref().is_empty())
        {
            self.staged = None;
        }
    }
}

impl<A: provided::raw::Bill> Consume for Retained<'_, '_, A> {
    fn remaining(&self) -> usize {
        self.as_ref().len()
    }

    fn try_consume(&mut self, amount: usize) -> Result<(), consume::Error> {
        if let Some(staged) = &mut self.staged {
            staged.try_consume(amount)?;
        } else if let Some(plain) = &mut self.plain {
            plain.try_consume(amount)?;
        } else {
            return consume::Error::check(amount, 0);
        }
        // SAFETY: the selected head successfully consumed exactly amount.
        unsafe { self.advance(amount) };
        Ok(())
    }

    fn consume_max(&mut self, max: usize) -> usize {
        let used = if let Some(staged) = &mut self.staged {
            staged.consume_max(max)
        } else {
            self.plain
                .as_mut()
                .map_or(0, |plain| plain.consume_max(max))
        };
        // SAFETY: the selected head returned the count it consumed, or there was no head.
        unsafe { self.advance(used) };
        used
    }
}

// SAFETY: the admitted prefix, view and slice select the same exclusive head.
unsafe impl<A: provided::raw::Bill> buffer::raw::Consume for Retained<'_, '_, A> {
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (cursor, end) = prefix.into_parts();
        let used = end.count().get() as usize;
        if let Some(staged) = &mut cursor.staged {
            // SAFETY: a present staged owner is the exact current head.
            buffer::raw::Consume::consume(unsafe { buffer::raw::Input::from_parts(staged, end) });
        } else if let Some(plain) = &mut cursor.plain {
            // SAFETY: the current view is this cursor's authenticated plaintext suffix.
            buffer::raw::Consume::consume(unsafe { buffer::raw::Input::from_parts(plain, end) });
        }
        // SAFETY: End is positive and admitted against this exact head, so one
        // of the two retained owners consumed that prefix.
        unsafe { cursor.advance(used) };
    }
}

// SAFETY: each view exposes only the unchanged authenticated current head.
unsafe impl<'w, 'd, A: provided::raw::Bill> hold::raw::Retain<'d> for Retained<'w, 'd, A> {
    type Payer = A::Payer;

    fn try_copy<'p, T: From<storage::Owned<resident::Budget<'d>>>, B>(
        view: buffer::View<'_, Self>,
        budget: resident::Budget<'d, A::Payer>,
        out: slot::Vacant<'p, T, B>,
    ) -> Result<slot::Occupied<'p, T, B>, hold::Error> {
        let selected =
            bounded::Value::from_raw(unsafe { bounded::raw::Input::new(view.as_slice()) });
        Ok(storage::Owned::try_copy(&selected, budget.any(), out)?)
    }

    fn try_retain<
        'p,
        T: From<storage::Shared<hold::Owner<'d>>> + From<storage::Owned<resident::Budget<'d>>>,
        B,
    >(
        view: buffer::View<'_, Self>,
        budget: resident::Budget<'d, A::Payer>,
        out: slot::Vacant<'p, T, B>,
    ) -> Result<slot::Occupied<'p, T, B>, hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bounded::Value<Pooled<'w>> as hold::raw::Retain<'d>>::try_retain(
                view,
                budget.any(),
                out,
            )
        } else if let Some(plain) = &source.plain {
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain) };
            <crate::Shared<'d, A> as hold::raw::Retain<'d>>::try_retain(view, budget, out)
        } else {
            Ok(out.insert(T::from(storage::Shared::<hold::Owner<'_>>::EMPTY)))
        }
    }

    fn try_share<'p, T: From<storage::Shared<hold::Owner<'d>>>, B>(
        view: buffer::View<'_, Self>,
        budget: resident::Budget<'d, A::Payer>,
        limit: limits::Bound,
        out: slot::Vacant<'p, T, B>,
    ) -> Result<
        ControlFlow<slot::Vacant<'p, T, B>, slot::Occupied<'p, T, B>>,
        Rejected<slot::Vacant<'p, T, B>, hold::Error>,
    > {
        let source = view.source();
        if let Some(staged) = &source.staged {
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bounded::Value<Pooled<'w>> as hold::raw::Retain<'d>>::try_share(
                view,
                budget.any(),
                limit,
                out,
            )
        } else if let Some(plain) = &source.plain {
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain) };
            <crate::Shared<'d, A> as hold::raw::Retain<'d>>::try_share(view, budget, limit, out)
        } else {
            Ok(ControlFlow::Break(out))
        }
    }
}
impl<A: provided::raw::Bill> buffer::Residency for Retained<'_, '_, A> {
    fn resident(&self) -> usize {
        if let Some(staged) = &self.staged {
            buffer::Residency::resident(staged)
        } else {
            self.plain.as_ref().map_or(0, buffer::Residency::resident)
        }
    }
}
