use crate::error;
use o3::base::num::bounded::Usize;
use std::mem::{self, MaybeUninit};

use crate::state::direct::Cursor;
use dope::core::io::transfer;
use dope::manifold::network::wire::receive;
use o3::buffer::write::consume::scope;
use o3::buffer::{
    self,
    bytes::bounded,
    hold, pool,
    pool::owners,
    resident, storage,
    write::consume::{self, Consume},
};

type Staged<'w> = storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'w>>>>;

/// Authenticated plaintext in its original pooled and provided owners.
pub struct Retained<'w, 'd> {
    pub(super) staged: Option<bounded::Value<Staged<'w>>>,
    pub(super) plain: Option<Cursor<'d>>,
    pub(super) remaining: transfer::Len,
}

impl transfer::Length for Retained<'_, '_> {
    fn len(&self) -> transfer::Len {
        self.remaining
    }
}

impl AsRef<[u8]> for Retained<'_, '_> {
    fn as_ref(&self) -> &[u8] {
        if let Some(staged) = &self.staged {
            staged.as_ref()
        } else {
            self.plain.as_ref().map_or(&[], AsRef::as_ref)
        }
    }
}

// SAFETY: staged then plain expose their admitted heads; consumption keeps the same suffix.
unsafe impl<'d> receive::raw::Cursor<'d> for Retained<'_, 'd> {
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
        self.remaining = self.plain.as_ref().map_or(transfer::Len::ZERO, |plain| {
            transfer::Length::len(&plain.view())
        });
        Ok(self.remaining.nonzero())
    }
}

const _: () = assert!(
    mem::size_of::<Retained<'_, '_>>()
        <= mem::size_of::<
            Option<storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'_>>>>>,
        >() + mem::size_of::<Option<Cursor<'_>>>()
            + mem::size_of::<usize>()
);

impl<'w, 'd> Retained<'w, 'd> {
    pub(in crate::tls) fn try_new(
        staged: Option<Staged<'w>>,
        plain: Cursor<'d>,
    ) -> Result<Option<Self>, error::Error> {
        let staged = staged.filter(|chunk| !chunk.as_ref().is_empty());
        let body = plain.as_ref().len();
        let plain = (body != 0).then_some(plain);
        let stage = staged.as_ref().map_or(0, |chunk| chunk.as_ref().len());
        let len = Usize::<{ transfer::MAX_BYTES }>::ZERO
            .try_add(stage)
            .map_err(error::Error::Staged)?
            .try_add(body)
            .map_err(error::Error::Retained)?;
        if len.get() == 0 {
            return Ok(None);
        }
        let staged = staged.map(|chunk| {
            // SAFETY: the first addition admitted this stable owner's exact length within MAX_BYTES.
            bounded::Value::from_raw(unsafe { bounded::raw::Input::new(chunk) })
        });
        Ok(Some(Self {
            staged,
            plain,
            remaining: transfer::Len::from_count(len),
        }))
    }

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

impl Consume for Retained<'_, '_> {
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
unsafe impl buffer::raw::Consume for Retained<'_, '_> {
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
unsafe impl<'w, 'd> hold::raw::Retain<'d> for Retained<'w, 'd> {
    fn try_copy<T: From<storage::Owned<resident::Budget<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            // SAFETY: the selected range belongs to this same staged head.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bounded::Value<Staged<'w>> as hold::raw::Retain<'d>>::try_copy(view, budget, place)
        } else if let Some(plain) = &source.plain {
            // SAFETY: the cursor's authenticated range is within this same backing.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain.backing()) };
            <crate::Shared<'d> as hold::raw::Retain<'d>>::try_copy(view, budget, place)
        } else {
            place.write(T::from(storage::Owned::default()));
            Ok(())
        }
    }

    fn try_retain<
        T: From<storage::Shared<hold::Owner<'d>>> + From<storage::Owned<resident::Budget<'d>>>,
    >(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        place: &mut MaybeUninit<T>,
    ) -> Result<(), hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            // SAFETY: the selected range belongs to this same staged head.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bounded::Value<Staged<'w>> as hold::raw::Retain<'d>>::try_retain(view, budget, place)
        } else if let Some(plain) = &source.plain {
            // SAFETY: the cursor's authenticated range is within this same backing.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain.backing()) };
            <crate::Shared<'d> as hold::raw::Retain<'d>>::try_retain(view, budget, place)
        } else {
            place.write(T::from(storage::Shared::<hold::Owner<'_>>::EMPTY));
            Ok(())
        }
    }

    fn try_share<T: From<storage::Shared<hold::Owner<'d>>>>(
        view: buffer::View<'_, Self>,
        budget: &resident::Budget<'d>,
        limit: usize,
        place: &mut MaybeUninit<T>,
    ) -> Result<bool, hold::Error> {
        let source = view.source();
        if let Some(staged) = &source.staged {
            // SAFETY: the selected range belongs to this same staged head.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, staged) };
            <bounded::Value<Staged<'w>> as hold::raw::Retain<'d>>::try_share(
                view, budget, limit, place,
            )
        } else if let Some(plain) = &source.plain {
            // SAFETY: the cursor's authenticated range is within this same backing.
            let view = unsafe { <_ as hold::raw::Retain<'d>>::project(view, plain.backing()) };
            <crate::Shared<'d> as hold::raw::Retain<'d>>::try_share(view, budget, limit, place)
        } else {
            Ok(false)
        }
    }
}
impl buffer::Residency for Retained<'_, '_> {
    fn resident(&self) -> usize {
        if let Some(staged) = &self.staged {
            buffer::Residency::resident(staged)
        } else {
            self.plain
                .as_ref()
                .map_or(0, |plain| buffer::Residency::resident(plain.backing()))
        }
    }
}
