use std::mem;

use dope_core::{
    driver,
    driver::{
        retained::flight::{self, cancel},
        route::{self, Identity, KeyTag},
        schedule::ready,
    },
    io::{
        event::net::{connect, tuning},
        fd::handles,
        socket::{self, option, pending},
    },
};

use crate::network::connection;
use crate::network::connection::duplex::state;
use crate::network::connection::pool;
use crate::network::connection::pool::change::close;

pub(crate) enum Setup<'d, ID: Identity> {
    CreatingTargeted(Targeted<'d, ID, handles::Creation<'d>>),
    Idle(handles::Descriptor<'d>),
    IdleTargeted(Targeted<'d, ID, handles::Descriptor<'d>>),
    Tuning(pending::Tuning<'d>, Intent),
    Connecting(Targeted<'d, ID, pending::Connection<'d>>, Intent),
    Done(handles::Descriptor<'d>),
    Connected(Targeted<'d, ID, handles::Descriptor<'d>>),
    Detached(ready::Handle<'d>),
}

#[derive(Clone, Copy)]
pub(crate) enum Intent {
    Live,
    Closing,
}

pub(crate) struct Targeted<'d, ID: Identity, T> {
    inner: T,
    stored: pool::outbound::Stored<'d, ID>,
}

pub(crate) enum Close<'d, ID: Identity> {
    Creating(Targeted<'d, ID, handles::Creation<'d>>),
    Idle(handles::Descriptor<'d>),
    Done(handles::Descriptor<'d>),
    IdleTargeted(Targeted<'d, ID, handles::Descriptor<'d>>),
    Connected(Targeted<'d, ID, handles::Descriptor<'d>>),
}

pub(crate) enum Completion<C, E = dope_core::Errno> {
    Ready,
    Failed(E),
    Cancelled,
    Stale(C),
}

pub(crate) enum Submission {
    Pending,
    Failed(pending::Cause),
}

pub(crate) enum Cancellation {
    Ready,
    Pending,
    Retry,
    Rejected(cancel::Failure),
}

pub(crate) enum Retire<'d, ID: Identity> {
    Ready {
        close: Close<'d, ID>,
        handle: ready::Handle<'d>,
    },
    Pending(Setup<'d, ID>),
    Unavailable(Setup<'d, ID>),
}

impl<'d, ID: Identity> Setup<'d, ID> {
    pub(crate) fn take(&mut self) -> Self {
        let detached = Self::Detached(self.ready_handle());
        mem::replace(self, detached)
    }

    pub(crate) fn targeted(socket: handles::Creation<'d>, stored: pool::outbound::Stored<'d, ID>) -> Self {
        Self::CreatingTargeted(Targeted::new(socket, stored))
    }

    pub(in crate::network::connection) fn tuned(
        self,
        done: tuning::Completion<'d>,
        state: &state::State,
    ) -> (Self, Completion<tuning::Completion<'d>>) {
        match self {
            Self::Tuning(item, intent) => {
                let (fd, result) = match item.complete(done) {
                    Ok(pair) => pair,
                    Err(mismatch) => {
                        let (item, done) = mismatch.into_parts();
                        return (Self::Tuning(item, intent), Completion::Stale(done));
                    }
                };
                match result {
                    Ok(()) if state.is_closing() => (Self::Idle(fd), Completion::Cancelled),
                    Ok(()) => (Self::Done(fd), Completion::Ready),
                    Err(error) => (Self::Idle(fd), Completion::Failed(error)),
                }
            }
            state => (state, Completion::Stale(done)),
        }
    }

    pub(in crate::network::connection) fn created<A: socket::Prepared>(
        self,
        made: handles::CreatedSlot<'d>,
        opts: option::Set,
        addr: &A,
        target: route::Target<'d, ID>,
        flights: &flight::Slots<'d, ID>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> (Self, Submission) {
        let targeted = match self {
            Self::CreatingTargeted(targeted) => targeted,
            state => return (state, Submission::Pending),
        };
        let (socket, stored) = targeted.into_parts();
        let fd = match made.try_join(socket) {
            Ok(join) => join.activate(),
            Err((socket, made)) => {
                drop(made);
                return (
                    Self::CreatingTargeted(Targeted::new(socket, stored)),
                    Submission::Pending,
                );
            }
        };
        match connection::connect(fd, addr, target, flights, driver.reborrow(), opts) {
            Ok(conn) => (
                Self::Connecting(Targeted::new(conn, stored), Intent::Live),
                Submission::Pending,
            ),
            Err(reject) => {
                let (fd, cause) = reject.into_parts();
                (
                    Self::IdleTargeted(Targeted::new(fd, stored)),
                    Submission::Failed(cause),
                )
            }
        }
    }

    pub(crate) fn complete(
        self,
        done: connect::Completion<'d>,
    ) -> (Self, Completion<connect::Completion<'d>, connect::Error>) {
        if let Self::Connecting(targeted, intent) = self {
            let (item, stored) = targeted.into_parts();
            let (fd, result) = match item.complete(done) {
                Ok(pair) => pair,
                Err(mismatch) => {
                    let (item, done) = mismatch.into_parts();
                    return (
                        Self::Connecting(Targeted::new(item, stored), intent),
                        Completion::Stale(done),
                    );
                }
            };
            return match result {
                Ok(()) => (
                    Self::Connected(Targeted::new(fd, stored)),
                    match intent {
                        Intent::Live => Completion::Ready,
                        Intent::Closing => Completion::Cancelled,
                    },
                ),
                Err(error) => (
                    Self::IdleTargeted(Targeted::new(fd, stored)),
                    Completion::Failed(error),
                ),
            };
        }
        (self, Completion::Stale(done))
    }

    pub(crate) fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        if let Self::Idle(fd) | Self::Done(fd) = self {
            return Some(fd);
        }
        if let Self::IdleTargeted(targeted) | Self::Connected(targeted) = self {
            return Some(targeted.inner());
        }
        self.pending_fd()
    }

    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        match self {
            Self::CreatingTargeted(targeted) => targeted.inner().ready_handle(),
            Self::Idle(fd) | Self::Done(fd) => fd.ready_handle(),
            Self::IdleTargeted(targeted) | Self::Connected(targeted) => {
                targeted.inner().ready_handle()
            }
            Self::Tuning(item, _) => item.fd().ready_handle(),
            Self::Connecting(targeted, _) => targeted.inner().fd().ready_handle(),
            Self::Detached(handle) => *handle,
        }
    }

    #[inline]
    pub(crate) fn retire(self) -> Retire<'d, ID> {
        let (handle, close) = match self {
            Self::CreatingTargeted(value) => (value.inner().ready_handle(), Close::Creating(value)),
            Self::Idle(value) => (value.ready_handle(), Close::Idle(value)),
            Self::Done(value) => (value.ready_handle(), Close::Done(value)),
            Self::IdleTargeted(value) => (value.inner().ready_handle(), Close::IdleTargeted(value)),
            Self::Connected(value) => (value.inner().ready_handle(), Close::Connected(value)),
            pending @ (Self::Tuning(..) | Self::Connecting(..)) => {
                return Retire::Pending(pending);
            }
            unavailable @ Self::Detached(_) => return Retire::Unavailable(unavailable),
        };
        Retire::Ready { close, handle }
    }

    pub(crate) fn pending_fd(&self) -> Option<&handles::Descriptor<'d>> {
        if let Self::Tuning(item, _) = self {
            return Some(item.fd());
        }
        if let Self::Connecting(targeted, _) = self {
            return Some(targeted.inner().fd());
        }
        None
    }

    pub(crate) fn cancel(&mut self, driver: &mut driver::Context<'_, 'd>) -> Cancellation {
        let (intent, result) = match self {
            Self::Tuning(item, intent @ Intent::Live) => {
                (intent, item.try_cancel(driver).map_err(cancel::Error::Full))
            }
            Self::Connecting(targeted, intent @ Intent::Live) => {
                (intent, targeted.inner.try_cancel(driver))
            }
            Self::Tuning(_, Intent::Closing) | Self::Connecting(_, Intent::Closing) => {
                return Cancellation::Pending;
            }
            _ => return Cancellation::Ready,
        };
        match result {
            Ok(()) => {
                *intent = Intent::Closing;
                Cancellation::Pending
            }
            Err(cancel::Error::Full(_)) => Cancellation::Retry,
            Err(cancel::Error::Rejected(cause)) => {
                *intent = Intent::Closing;
                Cancellation::Rejected(cause)
            }
        }
    }

    pub(in crate::network::connection) fn established(&self) -> Option<&handles::Descriptor<'d>> {
        if let Self::Done(fd) = self {
            return Some(fd);
        }
        self.connected()
    }

    pub(crate) fn connected(&self) -> Option<&handles::Descriptor<'d>> {
        if let Self::Connected(targeted) = self {
            return Some(targeted.inner());
        }
        None
    }
}

impl<'d, ID: Identity, T> Targeted<'d, ID, T> {
    const fn new(inner: T, stored: pool::outbound::Stored<'d, ID>) -> Self {
        Self { inner, stored }
    }

    const fn inner(&self) -> &T {
        &self.inner
    }

    fn into_parts(self) -> (T, pool::outbound::Stored<'d, ID>) {
        (self.inner, self.stored)
    }
}

impl<'d, ID: Identity> Close<'d, ID> {
    pub(crate) const fn kind(&self) -> close::Kind {
        match self {
            Self::Done(_) => close::Kind::Connected,
            Self::Creating(_) | Self::Idle(_) | Self::IdleTargeted(_) | Self::Connected(_) => {
                close::Kind::Opening
            }
        }
    }

    pub(crate) fn restore(self) -> Setup<'d, ID> {
        match self {
            Self::Creating(value) => Setup::CreatingTargeted(value),
            Self::Idle(value) => Setup::Idle(value),
            Self::Done(value) => Setup::Done(value),
            Self::IdleTargeted(value) => Setup::IdleTargeted(value),
            Self::Connected(value) => Setup::Connected(value),
        }
    }

    pub(crate) fn close(self, driver: &mut driver::Context<'_, 'd>) {
        match self {
            Self::Creating(targeted) => targeted.inner.detach(),
            Self::Idle(fd) | Self::Done(fd) => fd.close(driver),
            Self::IdleTargeted(targeted) | Self::Connected(targeted) => {
                targeted.inner.close(driver)
            }
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<Targeted<'_, KeyTag<0>, handles::Descriptor<'_>>>()
            == mem::size_of::<handles::Descriptor<'_>>()
    );
    assert!(mem::size_of::<Setup<'_, KeyTag<0>>>() == 4 * mem::size_of::<usize>());
    assert!(
        mem::align_of::<Setup<'_, KeyTag<0>>>()
            == mem::align_of::<Option<pending::Connection<'_>>>()
    );
};
