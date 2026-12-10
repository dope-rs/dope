pub(crate) use borrowed::Borrowed;
pub(crate) use entry::Entry;
pub(crate) use fixed::Fixed;
pub(crate) use flags::Flags;
use o3::base::num::bounded;
pub(crate) use owned::Owned;
use std::os::fd;
pub(crate) use submit::Submit;

mod borrowed;
mod entry;
mod fixed;
mod flags;
mod owned;
pub(crate) mod raw;
mod source;
mod submit;

/// Number of submission entries currently pending in the queue.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[repr(transparent)]
pub(crate) struct Pending(bounded::raw::U32<0, { u32::MAX }>);

impl From<Pending> for bounded::raw::U32<0, { u32::MAX }> {
    fn from(value: Pending) -> Self {
        value.0
    }
}

impl Pending {
    pub(crate) const fn from_raw(raw: u32) -> Self {
        Self(bounded::raw::U32::clamp(raw as usize))
    }

    pub(crate) const fn is_zero(self) -> bool {
        self.0.get() == 0
    }
}

pub(crate) enum Descriptor {
    File(fd::RawFd),
    Fixed(Fixed),
}

impl From<fd::BorrowedFd<'_>> for Descriptor {
    fn from(fd: fd::BorrowedFd<'_>) -> Self {
        Self::File(fd::AsRawFd::as_raw_fd(&fd))
    }
}

impl Descriptor {
    const fn encode(self) -> (i32, u8) {
        match self {
            Self::File(raw) => (raw, 0),
            Self::Fixed(slot) => (slot.index() as i32, Flags::FIXED_FILE.raw()),
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Pending>() == std::mem::size_of::<u32>());
    assert!(std::mem::align_of::<Pending>() == std::mem::align_of::<u32>());
};
