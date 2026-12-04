use dope_core::io::transfer;
use o3::buffer::{
    self,
    write::consume::{self, scope},
};
use std::num::NonZero;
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
unsafe impl<'d> Cursor<'d> for crate::Shared<'d> {
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        Ok(transfer::Length::len(self).nonzero())
    }
}

// SAFETY: the default admits the current Lease slice; consumption keeps its exact suffix.
unsafe impl<'d> Cursor<'d> for crate::Received<'d> {}
