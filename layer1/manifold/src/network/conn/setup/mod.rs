use crate::network::{
    conn::{self, state},
    listener,
};
use dope_core::{
    dope_sys::engine::admit,
    driver::{self, schedule::ready},
    io::{
        fd::handles,
        socket::{self, pending},
    },
};
use std::{mem, task::Poll};

pub mod raw;

/// The C layout keeps each native owner at the same payload address through completion.
#[repr(C, u8)]
pub enum Setup<C = (), D = (), T = (), N = ()> {
    Creating(C),
    Idle(D),
    Tuning(T),
    Connecting(N),
    Connected(D),
}

pub(crate) enum Completion<E = dope_core::Errno> {
    Ready,
    Failed(E),
    Cancelled,
    Stale,
}

pub(crate) enum Submission {
    Pending,
    Failed(pending::Cause),
}

pub trait Native<'d>: raw::Release<'d> + listener::raw::Backing + Sized {
    type Fd: socket::raw::Endpoint<'d>;

    fn fd(&self) -> Option<&Self::Fd>;
    fn ready(
        &self,
    ) -> (
        <Self::Fd as socket::raw::Endpoint<'d>>::Receiver,
        ready::Target<'d>,
    );

    fn receiver(&self) -> <Self::Fd as socket::raw::Endpoint<'d>>::Receiver {
        self.ready().0
    }

    fn wake_target(&self) -> ready::Target<'d> {
        self.ready().1
    }
    fn is_connected(&self) -> bool;

    fn stream<'a>(_: &'a Self::Fd) -> Option<&'a socket::raw::Stream<'d>> {
        None
    }

    fn cancel(
        &mut self,
        _: &mut state::Close,
        _: &mut driver::Local<'d>,
    ) -> Result<Poll<()>, admit::Error<crate::CancelRejection>> {
        Ok(Poll::Ready(()))
    }
}

pub struct Owned<'d> {
    stream: socket::raw::Stream<'d>,
    root: ready::Target<'d>,
}

impl<'d> AsRef<socket::raw::Stream<'d>> for Owned<'d> {
    fn as_ref(&self) -> &socket::raw::Stream<'d> {
        &self.stream
    }
}

impl<'d> Native<'d> for Owned<'d> {
    type Fd = socket::raw::Stream<'d>;

    fn fd(&self) -> Option<&Self::Fd> {
        Some(&self.stream)
    }

    fn stream<'a>(fd: &'a Self::Fd) -> Option<&'a socket::raw::Stream<'d>> {
        Some(fd)
    }

    fn ready(
        &self,
    ) -> (
        <Self::Fd as socket::raw::Endpoint<'d>>::Receiver,
        ready::Target<'d>,
    ) {
        (socket::raw::Endpoint::receiver(&self.stream), self.root)
    }

    fn is_connected(&self) -> bool {
        true
    }
}

impl<'d> Native<'d> for conn::Setup<'d> {
    type Fd = handles::Descriptor<'d>;
    fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        Some(match self {
            Self::Creating(_) => return None,
            Self::Idle(fd) | Self::Connected(fd) => fd,
            Self::Tuning(owner) => owner.fd(),
            Self::Connecting(owner) => owner.fd(),
        })
    }

    fn ready(&self) -> (ready::Handle<'d>, ready::Target<'d>) {
        let handle = self.ready_handle();
        (handle, handle.target())
    }

    fn is_connected(&self) -> bool {
        matches!(self, Self::Connected(_))
    }

    fn cancel(
        &mut self,
        close: &mut state::Close,
        driver: &mut driver::Local<'d>,
    ) -> Result<Poll<()>, admit::Error<crate::CancelRejection>> {
        let result = match self {
            Self::Tuning(owner) if close.can_cancel() => {
                owner.try_cancel(driver).map_err(admit::Error::Full)
            }
            Self::Connecting(owner) if close.can_cancel() => owner.try_cancel(driver),
            Self::Tuning(_) | Self::Connecting(_) => return Ok(Poll::Pending),
            Self::Creating(_) | Self::Idle(_) | Self::Connected(_) => return Ok(Poll::Ready(())),
        };
        match result {
            Ok(()) => {
                close.mark_cancel();
                Ok(Poll::Pending)
            }
            Err(error @ admit::Error::Full(_)) => Err(error),
            Err(error @ admit::Error::Rejected(_)) => {
                close.deny_cancel();
                Err(error)
            }
        }
    }
}

impl<'d> conn::Setup<'d> {
    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        match self {
            Self::Creating(owner) => return owner.ready_handle(),
            Self::Idle(fd) | Self::Connected(fd) => fd,
            Self::Tuning(owner) => owner.fd(),
            Self::Connecting(owner) => owner.fd(),
        }
        .ready_handle()
    }
}

const _: () = {
    assert!(mem::size_of::<Setup>() == 1);
    assert!(mem::align_of::<Setup>() == 1);
    assert!(mem::size_of::<conn::Setup<'_>>() == 4 * mem::size_of::<usize>());
};
