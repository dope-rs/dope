use std::os::fd;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(C)]
pub struct Id<S> {
    slot: S,
    fd: fd::RawFd,
}

impl<S: Copy> Id<S> {
    pub fn new(slot: S, fd: fd::RawFd) -> Self {
        Self { slot, fd }
    }

    pub fn slot(self) -> S {
        self.slot
    }

    pub fn fd(self) -> fd::RawFd {
        self.fd
    }
}
