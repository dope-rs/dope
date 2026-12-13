use std::os::fd;

use dope_sys::io::poll;
use o3::alloc;

use crate::{Backend, Errno};

/// Owns readiness storage while borrowing every registered descriptor.
pub struct Set<'fd, P, const PREFIX: usize> {
    entries: poll::Entries<'fd>,
    parents: &'fd [P],
}

impl<'fd, P, const PREFIX: usize> Set<'fd, P, PREFIX> {
    pub fn try_new(
        prefix: [fd::BorrowedFd<'fd>; PREFIX],
        parents: &'fd [P],
        source: impl FnMut(&'fd P) -> fd::BorrowedFd<'fd>,
    ) -> Result<Self, alloc::Error> {
        let sources = prefix.into_iter().chain(parents.iter().map(source));
        let mut entries = alloc::Global.try_vec(sources.size_hint().0)?;
        entries.extend(sources.map(poll::Entry::readable));
        Ok(Self {
            entries: poll::Entries::try_new(entries)?,
            parents,
        })
    }

    pub const fn len(&self) -> usize {
        self.parents.len()
    }

    pub const fn is_empty(&self) -> bool {
        self.parents.is_empty()
    }

    pub fn poll(&mut self, timeout: i32) -> Result<Option<Ready<'_, 'fd, P>>, Errno> {
        let Some(entries) = self.entries.wait::<Backend>(timeout)? else {
            return Ok(None);
        };
        let mut entries = entries.iter_mut();
        for entry in entries.by_ref().take(PREFIX) {
            if entry.is_ready() {
                return Ok(Some(Ready {
                    entry,
                    parent: None,
                }));
            }
        }
        for (entry, parent) in entries.zip(self.parents) {
            if entry.is_ready() {
                return Ok(Some(Ready {
                    entry,
                    parent: Some(parent),
                }));
            }
        }
        unreachable!("ready")
    }
}

pub struct Ready<'set, 'fd, P> {
    entry: &'set mut poll::Entry<'fd>,
    parent: Option<&'fd P>,
}

impl<'fd, P> Ready<'_, 'fd, P> {
    pub const fn parent(&self) -> Option<&'fd P> {
        self.parent
    }

    pub fn retire(self) {
        self.entry.retire();
    }
}
