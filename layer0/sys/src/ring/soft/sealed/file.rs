use crate::{kernel, ring::soft::sealed::task};
use std::{
    collections,
    os::fd::{self, AsFd as _},
};

/// the entries that wait on a descriptor, by direction
pub(super) type Waits = [collections::VecDeque<task::Task>; 2];

/// a registered file
pub(super) struct File {
    pub(super) own: Option<fd::OwnedFd>,
    pub(super) waits: Waits,
}

impl From<fd::OwnedFd> for File {
    fn from(own: fd::OwnedFd) -> Self {
        Self {
            own: Some(own),
            waits: [4, 2].map(collections::VecDeque::with_capacity),
        }
    }
}

impl File {
    /// the file and who waits on it, until it is reset
    pub(super) fn line(&mut self) -> Option<(fd::BorrowedFd<'_>, &mut Waits)> {
        let own = self.own.as_ref()?;
        Some((own.as_fd(), &mut self.waits))
    }

    pub(super) fn find(
        files: &[Option<Self>],
        slot: u32,
    ) -> Result<fd::BorrowedFd<'_>, kernel::Error> {
        let file = files.get(slot as usize).and_then(Option::as_ref);
        match file.and_then(|file| file.own.as_ref()) {
            Some(own) => Ok(own.as_fd()),
            None => Err(kernel::Error::Closed),
        }
    }
}
