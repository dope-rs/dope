use crate::network::wire::{
    self,
    receive::{Billed, Chunk, mode},
};
use dope_core::io::transfer;
use o3::buffer::{
    self, hold,
    hold::limits,
    resident::Budget,
    storage::{Owned, Shared, provided},
    write::consume::{self, scope},
};
use o3::mem::{Rejected, slot};
use std::num::NonZero;
use std::ops::ControlFlow;
use std::{num, option};

/// # Safety
/// Len is exact, at most MAX_ITEMS, and decreases only through next.
/// MAX_ITEMS is fixed for the type and at most 32.
pub unsafe trait Batch: ExactSizeIterator {
    const MAX_ITEMS: num::NonZero<usize> = num::NonZero::<usize>::MIN;
}

// SAFETY: the option iterator contains at most one item and consumes it once.
unsafe impl<T> Batch for option::IntoIter<T> {}

/// # Safety
/// Heads keep their backing and contents; lengths are exact, with None only for an empty head.
/// Successor finishes the head; partial consumption preserves its exact suffix. Errors and terminal None retain valid ownership.
pub unsafe trait Cursor<'d>:
    consume::Consume + buffer::raw::Consume + transfer::Length
{
    /// Admits the exact positive extent exposed by the current view.
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        let Some(count) = NonZero::new(self.as_ref().len()) else {
            return Ok(None);
        };
        let len = transfer::NonZero::try_new(count.get()).ok_or(scope::Error::Maximum {
            count,
            maximum: transfer::MAX_BYTES as u32,
        })?;
        Ok(Some(len))
    }

    /// Commits a whole head and selects its successor. A terminal cursor is released by its owner.
    fn successor(&mut self) -> Result<Option<transfer::NonZero>, scope::Error> {
        Ok(None)
    }
}

// SAFETY: native Length and prefix consumption describe the same current Shared slice.
unsafe impl<'d, A: provided::raw::Bill> Cursor<'d> for crate::Shared<'d, A> {
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        Ok(transfer::Length::len(self).nonzero())
    }
}

// SAFETY: the default admits the current Lease slice; consumption keeps its exact suffix.
unsafe impl<'d> Cursor<'d> for crate::Received<'d> {}

// SAFETY: the inner cursor owns the complete head and every prefix operation.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w> Cursor<'d>
    for Chunk<'w, 'd, W, A, mode::Disabled>
{
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        self.inner.0.head_len()
    }

    fn successor(&mut self) -> Result<Option<transfer::NonZero>, scope::Error> {
        self.inner.0.successor()
    }
}

fn cursor<'a, 'w, 'd: 'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit>(
    view: buffer::View<'a, Chunk<'w, 'd, W, A, C>>,
) -> buffer::View<'a, Billed<'w, 'd, W, A>> {
    // SAFETY: Chunk borrows all its bytes from this cursor. The range and its loan are unchanged.
    unsafe { hold::raw::Retain::project(view, &view.source().inner.0) }
}

// SAFETY: each operation delegates the selected range and output place to the original cursor.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit>
    hold::raw::Retain<'d> for Chunk<'w, 'd, W, A, C>
{
    type Payer = A::Payer;

    fn try_copy<'p, T: From<Owned<Budget<'d>>>, B>(
        view: buffer::View<'_, Self>,
        budget: Budget<'d, Self::Payer>,
        out: slot::Vacant<'p, T, B>,
    ) -> Result<slot::Occupied<'p, T, B>, hold::Error> {
        hold::raw::Retain::try_copy(cursor(view), budget, out)
    }

    fn try_retain<'p, T: From<Shared<hold::Owner<'d>>> + From<Owned<Budget<'d>>>, B>(
        view: buffer::View<'_, Self>,
        budget: Budget<'d, Self::Payer>,
        out: slot::Vacant<'p, T, B>,
    ) -> Result<slot::Occupied<'p, T, B>, hold::Error> {
        hold::raw::Retain::try_retain(cursor(view), budget, out)
    }

    fn try_share<'p, T: From<Shared<hold::Owner<'d>>>, B>(
        view: buffer::View<'_, Self>,
        budget: Budget<'d, Self::Payer>,
        limit: limits::Bound,
        out: slot::Vacant<'p, T, B>,
    ) -> Result<
        ControlFlow<slot::Vacant<'p, T, B>, slot::Occupied<'p, T, B>>,
        Rejected<slot::Vacant<'p, T, B>, hold::Error>,
    > {
        hold::raw::Retain::try_share(cursor(view), budget, limit, out)
    }
}

// SAFETY: the exclusive loan covers the same cursor and its already admitted prefix.
unsafe impl<'w, 'd: 'w, W: wire::Spec + 'w, A: provided::raw::Bill + 'w, C: mode::Credit>
    buffer::raw::Consume for Chunk<'w, 'd, W, A, C>
{
    fn consume<const MAX: u32>(prefix: buffer::raw::Input<&mut Self, scope::Prefix<MAX>>) {
        let (chunk, end) = prefix.into_parts();
        // SAFETY: consuming this prefix of the inner field consumes the very same bytes of Chunk.
        buffer::raw::Consume::consume(unsafe {
            buffer::raw::Input::from_parts(&mut chunk.inner.0, end)
        });
    }
}
