use std::{
    marker::PhantomData,
    os::{fd, fd::AsRawFd},
};

use o3::base::marker::ThreadBound;

use crate::{Errno, engine::admit, io::reactor::Full};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Interest {
    Readable,
    Closed,
}

#[derive(Clone, Copy, Debug)]
pub struct Source<'a> {
    fd: fd::RawFd,
    pub interest: Interest,
    owner: PhantomData<&'a ThreadBound>,
}

impl<'a> Source<'a> {
    pub fn new(fd: fd::BorrowedFd<'a>, interest: Interest) -> Self {
        Self {
            fd: fd.as_raw_fd(),
            interest,
            owner: PhantomData,
        }
    }
}

impl AsRawFd for Source<'_> {
    fn as_raw_fd(&self) -> fd::RawFd {
        self.fd
    }
}

pub struct Owner<Q> {
    value: Q,
    poll: Option<(fd::RawFd, Interest)>,
    _thread: ThreadBound,
}

impl<Q> Owner<Q> {
    pub const fn new(value: Q) -> Self {
        Self {
            value,
            poll: None,
            _thread: ThreadBound::NEW,
        }
    }

    pub fn bind(&mut self, interest: Interest) -> Source<'_>
    where
        Q: fd::AsFd,
    {
        let source = Source::new(self.value.as_fd(), interest);
        self.poll = Some((source.fd, interest));
        source
    }

    pub fn descriptor(&self) -> Option<Source<'_>> {
        self.poll.map(|(fd, interest)| Source {
            fd,
            interest,
            owner: PhantomData,
        })
    }

    pub fn owner(&self) -> &Q {
        &self.value
    }

    pub fn into_inner(self) -> Q {
        self.value
    }
}

/// Exact failure while arming the engine's retained shutdown source.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error<F> {
    Reactor(F),
    Full(Full),
    Register(Errno),
}

impl<F> From<admit::Error<F>> for Error<F> {
    fn from(error: admit::Error<F>) -> Self {
        match error {
            admit::Error::Full(full) => Self::Full(full),
            admit::Error::Rejected(cause) => Self::Reactor(cause),
        }
    }
}
