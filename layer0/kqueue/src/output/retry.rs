use std::{
    marker::PhantomData,
    ops::ControlFlow,
    os::fd::{self, AsFd as _},
};

use crate::{
    Backend,
    output::{
        ARM,
        pending::{Kind, Pending, Record},
        state::State,
    },
    store::change::Interest,
    store::table::Files,
};
use crate::{
    reactor::{
        ready::{Poll, acquire},
        retry::{self, Occupied as _, State as _, Vacancy as _},
    },
    table::{
        Files as _,
        change::{self, Changes as _, Id as _, Interest as _, Write as _},
    },
};
use dope_sys::{
    Errno,
    engine::admit,
    io::{
        reactor::{
            Full,
            complete::{self, Vacancy},
            ready::{self, Failure as _},
        },
        socket::{self, Socket as _},
    },
    table::change::{Filter, Index},
};
use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

pub struct Retry<'a, C: retry::Context, E, P> {
    pub(crate) files: &'a mut Files<C::Slots>,
    pub(crate) state: &'a mut State<Pending<C>>,
    pub(crate) poll: &'a mut P,
    pub(crate) event: PhantomData<fn() -> E>,
}

impl<C, E, P> Retry<'_, C, E, P>
where
    C: retry::Context,
    E: retry::Complete<C>,
    P: Poll<C::Slots, Files = Files<C::Slots>, Failure: ready::Failure<Operation = C::Operation>>,
{
    fn insert(
        state: &mut State<Pending<C>>,
        file: Interest<'_, C::Slots, { libc::EVFILT_WRITE }>,
        key: C::Key,
        kind: Kind<C>,
        errno: Errno,
        vacant: impl Vacancy<Event = E>,
    ) {
        let pending = Pending {
            target: key,
            record: Record {
                file: file.id(),
                kind,
            },
        };
        let vacancy = match state.vacancy(pending) {
            Ok(vacancy) => vacancy,
            Err(pending) => {
                vacant.push(pending.rejected(errno));
                return;
            }
        };
        file.arm(ARM, key.into());
        vacancy.commit();
    }
}

impl<'a, C, E, P> Retry<'a, C, E, P>
where
    C: retry::Context + 'a,
    C::Key: 'a,
    E: retry::Complete<C>,
    P: Poll<C::Slots, Files = Files<C::Slots>, Failure: ready::Failure<Operation = C::Operation>>,
{
    pub fn new(
        files: &'a mut Files<C::Slots>,
        state: &'a mut State<Pending<C>>,
        poll: &'a mut P,
    ) -> Self {
        Self {
            files,
            state,
            poll,
            event: PhantomData,
        }
    }

    pub fn try_cancel<F: From<P::Failure>>(
        self,
        key: C::Key,
        queue: &mut impl complete::Queue<Event = E>,
    ) -> Result<(), admit::Error<admit::Cause<F>>> {
        self.poll
            .check()
            .map_err(|cause| admit::Error::Rejected(admit::Cause::Reactor(cause.into())))?;
        let owner = self
            .state
            .occupied(key)
            .ok_or(admit::Error::Rejected(admit::Cause::Absent(admit::Absent)))?;
        let interest = self
            .files
            .write(owner.record().file)
            .map_err(P::Failure::from)
            .map_err(|cause| admit::Error::Rejected(admit::Cause::Reactor(cause.into())))?;
        let vacant = queue.vacant().ok_or(admit::Error::Full(Full))?;
        if let Some(interest) = interest {
            interest.cancel();
        }
        vacant.push(owner.remove().rejected(Errno::CANCELED));
        Ok(())
    }

    pub(crate) fn take_fd(&mut self, fd: fd::RawFd) -> ControlFlow<(), Option<C::Key>> {
        if self.poll.is_failed() {
            return ControlFlow::Break(());
        }
        let Some(owner) = self.state.occupied_fd(fd) else {
            return ControlFlow::Continue(None);
        };
        match self.files.write(owner.record().file) {
            Ok(Some(file)) => file.discard(),
            Ok(None) => {}
            Err(error) => {
                self.poll.fail(error.into());
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(Some(owner.remove().target))
    }

    pub(crate) fn connect(
        &mut self,
        key: C::Key,
        addr: socket::Deferred<<C::Slots as change::Slots>::Physical>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let Some((socket, file)) = acquire(self.files, self.poll, addr.slot(), C::CONNECT) else {
            return;
        };
        let errno = match addr.apply::<Backend, Errno, true>(socket) {
            Ok(()) => {
                vacant.push(E::connected(key, C::connected(Ok(()))));
                return;
            }
            Err(errno) => errno,
        };
        if errno == Errno::IN_PROGRESS || errno.is_block() {
            Self::insert(self.state, file, key, Kind::Connect, errno, vacant);
            return;
        }
        vacant.push(E::connected(key, C::connected(Err(errno))));
    }

    pub(crate) fn shutdown(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        vacant: impl Vacancy<Event = E>,
    ) {
        let result = match self.files.borrow(slot) {
            Some(file) => Backend::shutdown(file, socket::How::WRITE),
            None => Err(Errno::BAD_DESCRIPTOR),
        };
        let result = result.map(|()| bounded::raw::U32::<0, { MAX as u32 }>::exact::<0>().into());
        vacant.push(E::sent(key, C::sent(result)));
    }

    pub fn dispatch(&mut self, key: C::Key, error: Option<Errno>, vacant: impl Vacancy<Event = E>) {
        if self.poll.is_failed() {
            return;
        }
        let Some(owner) = self.state.occupied(key) else {
            return;
        };
        if let Some(errno) = error {
            vacant.push(owner.remove().rejected(errno));
            return;
        }
        let record = owner.record();
        let file = match self.files.try_socket(record.file) {
            Ok(file) => file.as_fd(),
            Err(cause) => {
                let op = match &record.kind {
                    Kind::Data(_) => C::SEND,
                    Kind::Connect => C::CONNECT,
                };
                self.poll.fail(P::Failure::missing(op, cause));
                owner.remove();
                return;
            }
        };
        let event = 'ready: {
            match &record.kind {
                Kind::Data(write) => {
                    if let retry::Attempt::Ready(result) = retry::Attempt::send::<C, _>(write, file)
                    {
                        break 'ready E::sent(key, result);
                    }
                }
                Kind::Connect => {
                    if let retry::Attempt::Ready(result) = retry::Attempt::connected::<C>(file) {
                        break 'ready E::connected(key, result);
                    }
                }
            }
            if let Some(interest) = self.files.edit().write(record.file) {
                interest.arm(ARM, key.into());
            } else {
                let error = Index::new(record.file.slot().into(), Filter::Write);
                self.poll.fail(error.into());
                owner.remove();
            }
            return;
        };
        owner.remove();
        vacant.push(event);
    }

    pub fn send(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        write: socket::Pending<C::Extent, C::Hold>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let Some((socket, file)) = acquire(self.files, self.poll, slot, C::SEND) else {
            return;
        };
        match retry::Attempt::send::<C, _>(&write, socket) {
            retry::Attempt::Ready(result) => vacant.push(E::sent(key, result)),
            retry::Attempt::Blocked(errno) => {
                Self::insert(self.state, file, key, Kind::Data(write), errno, vacant);
            }
        }
    }
}
