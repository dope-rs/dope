use dope_sys::{file::watch, kernel};
use std::{iter, mem, os::fd};

/// macOS has none, so making one returns `Platform`
#[derive(Debug)]
#[non_exhaustive]
pub enum Watch {}

impl fd::AsFd for Watch {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        match *self {}
    }
}

impl Watch {
    pub const fn new() -> Result<Self, watch::Error> {
        Err(watch::Error::Platform)
    }

    pub const fn mark(
        &self,
        _: fd::BorrowedFd<'_>,
        _: watch::Kind,
    ) -> Result<watch::Mark, watch::Error> {
        match *self {}
    }

    pub const fn leave(&self, _: watch::Mark) {
        match *self {}
    }

    pub fn read<'a>(
        &self,
        _: &'a mut [mem::MaybeUninit<u8>; 4096],
    ) -> Result<Option<iter::Empty<watch::Change<'a>>>, kernel::Error> {
        match *self {}
    }
}
