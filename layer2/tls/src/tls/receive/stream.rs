use std::mem;

use direct::source::Cursor;
use dope::core::io::transfer;
use dope::manifold::network::wire::receive::mode::access;
use o3::buffer::{bytes::bounded, pool, pool::owners, storage, write::consume};

use crate::state::direct;

pub(super) type Staged<'w> = storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'w>>>>;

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
unsafe impl<'d> access::Cursor<'d> for Retained<'_, 'd> {
    fn head_len(&self) -> Result<Option<transfer::NonZero>, consume::scope::Error> {
        Ok(self
            .staged
            .as_ref()
            .map_or(self.remaining, transfer::Length::len)
            .nonzero())
    }

    fn successor(&mut self) -> Result<Option<transfer::NonZero>, consume::scope::Error> {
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
        <= mem::size_of::<Option<storage::Shared<Option<owners::Edge<owners::Plain, pool::Borrowed<'_>>>>>>(
        ) + mem::size_of::<Option<Cursor<'_>>>()
            + mem::size_of::<usize>()
);
