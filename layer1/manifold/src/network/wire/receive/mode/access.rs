use std::num::NonZero;

use dope_core::io::{recv, transfer};
use o3::buffer::{
    self,
    write::consume::{self, scope},
};

/// The total length may cover multiple contiguous heads. Each head keeps its original storage.
/// # Safety
/// On success, `head_len` reports the exact current `AsRef` head length;
/// `None` requires an empty head. `successor` logically finishes that head
/// and reports the exact next head, or `None` when none remains. Its final
/// storage may remain owned after `None`.
/// Shared access preserves the head's backing, range and contents. A partial
/// `Consume::consume_max` removes exactly that prefix and leaves the same
/// suffix of the reported remaining length. Errors preserve valid ownership.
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
unsafe impl<'d> Cursor<'d> for recv::Shared<'d> {
    fn head_len(&self) -> Result<Option<transfer::NonZero>, scope::Error> {
        Ok(transfer::Length::len(self).nonzero())
    }
}

// SAFETY: the default admits the current Lease slice; consumption keeps its exact suffix.
unsafe impl<'d> Cursor<'d> for recv::Lease<'d> {}
