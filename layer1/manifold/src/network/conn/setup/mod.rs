use crate::network::conn::{
    self,
    pool::change::{self, close},
    state,
};
use dope_core::{
    dope_sys::engine::admit,
    driver::{self, schedule::ready},
    io::{fd::handles, socket::pending},
};
use std::{mem, ptr::NonNull, task::Poll};

pub(crate) mod raw;

/// The C layout keeps each native owner at the same payload address through completion.
#[repr(C, u8)]
pub(crate) enum Setup<C = (), D = (), T = (), N = ()> {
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

impl<'d> conn::Setup<'d> {
    pub(crate) fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        Some(match self {
            Self::Creating(_) => return None,
            Self::Idle(fd) | Self::Connected(fd) => fd,
            Self::Tuning(owner) => owner.fd(),
            Self::Connecting(owner) => owner.fd(),
        })
    }

    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        match self {
            Self::Creating(owner) => return owner.ready_handle(),
            Self::Idle(fd) | Self::Connected(fd) => fd,
            Self::Tuning(owner) => owner.fd(),
            Self::Connecting(owner) => owner.fd(),
        }
        .ready_handle()
    }

    pub(crate) fn terminal(
        &mut self,
    ) -> Option<(change::raw::Native<'d>, ready::Handle<'d>, close::Kind)> {
        let kind = if matches!(self, Self::Connected(_)) {
            close::Kind::Connected
        } else {
            close::Kind::Opening
        };
        let (native, handle) = match self {
            Self::Creating(owner) => {
                let handle = owner.ready_handle();
                (change::raw::Native::Creating(NonNull::from(owner)), handle)
            }
            Self::Idle(fd) | Self::Connected(fd) => {
                let handle = fd.ready_handle();
                (change::raw::Native::Descriptor(NonNull::from(fd)), handle)
            }
            Self::Tuning(_) | Self::Connecting(_) => return None,
        };
        Some((native, handle, kind))
    }

    pub(crate) fn cancel(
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

    pub(in crate::network::conn) fn established(&self) -> Option<&handles::Descriptor<'d>> {
        match self {
            Self::Connected(fd) => Some(fd),
            _ => None,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Setup>() == 1);
    assert!(mem::align_of::<Setup>() == 1);
    assert!(mem::size_of::<conn::Setup<'_>>() == 4 * mem::size_of::<usize>());
};
