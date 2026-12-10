use std::{
    marker::PhantomData,
    ops::ControlFlow,
    os::fd::{self, AsFd as _},
};

use crate::{
    Backend,
    output::{
        self, ARM, Data,
        pending::{Kind, Pending, Record},
        state::State,
    },
    store::change::Interest,
    store::table::Files,
};
use dope_sys::{
    Errno,
    engine::admit,
    io::{
        reactor::{
            Full,
            complete::{self, Vacancy},
            ready::{self, Failure as _},
            retry::{self, Occupied as _, State as _, Vacancy as _},
        },
        socket::{self, Socket as _, addr},
    },
    table::{
        Error, Files as _,
        change::{self, Interest as _, Write as _},
    },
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
    P: ready::Poll<
            C::Slots,
            Files = Files<C::Slots>,
            Failure: ready::Failure<Operation = C::Operation>,
        >,
{
    fn file<'a>(
        files: &'a mut Files<C::Slots>,
        poll: &mut P,
        slot: <C::Slots as change::raw::Slots>::Physical,
        op: C::Operation,
    ) -> ControlFlow<
        (),
        (
            fd::BorrowedFd<'a>,
            Interest<'a, C::Slots, { libc::EVFILT_WRITE }>,
        ),
    > {
        poll.execute(
            || files.output(slot),
            |error| match error {
                Error::Missing(cause) => P::Failure::missing(op, cause),
                Error::Index(error) => error.into(),
            },
        )
    }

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
    P: ready::Poll<
            C::Slots,
            Files = Files<C::Slots>,
            Failure: ready::Failure<Operation = C::Operation>,
        >,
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
        let Some(owner) = self.state.occupied_fd(fd) else {
            return ControlFlow::Continue(None);
        };
        match self
            .poll
            .execute(|| self.files.write(owner.record().file), P::Failure::from)
        {
            ControlFlow::Continue(Some(file)) => file.discard(),
            ControlFlow::Continue(None) => {}
            ControlFlow::Break(()) => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(Some(owner.remove().target))
    }

    pub(crate) fn connect(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::raw::Slots>::Physical,
        addr: addr::Addr<'_>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let (socket, file) = match Self::file(self.files, self.poll, slot, C::CONNECT) {
            ControlFlow::Continue(file) => file,
            ControlFlow::Break(()) => return,
        };
        let errno = match addr.try_connect::<Backend, Errno>(socket) {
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
        slot: <C::Slots as change::raw::Slots>::Physical,
        vacant: impl Vacancy<Event = E>,
    ) {
        let result = match self.files.borrow(slot) {
            Some(file) => Backend::shutdown(file, socket::How::WRITE),
            None => Err(Errno::BAD_DESCRIPTOR),
        };
        let result = result.map(|()| bounded::raw::U32::<0, { MAX as u32 }>::exact::<0>().into());
        vacant.push(E::sent(key, C::sent(result)));
    }

    /// # Safety
    /// If `key` selects a pending write, its bytes or message header and all
    /// its pointees must remain valid for native reads until completion or quiescence.
    pub unsafe fn dispatch(
        &mut self,
        key: C::Key,
        error: Option<Errno>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let Some(owner) = self.state.occupied(key) else {
            return;
        };
        if let Some(errno) = error {
            vacant.push(owner.remove().rejected(errno));
            return;
        }
        let record = owner.record();
        let op = match &record.kind {
            Kind::Data(_) => C::SEND,
            Kind::Connect => C::CONNECT,
        };
        let file = match self.poll.execute(
            || self.files.try_socket(record.file),
            |cause| P::Failure::missing(op, cause),
        ) {
            ControlFlow::Continue(file) => file.as_fd(),
            ControlFlow::Break(()) => {
                owner.remove();
                return;
            }
        };
        match &record.kind {
            Kind::Data(write) => {
                // SAFETY: dispatch retains the original input until this flight completes.
                if let retry::Attempt::Ready(result) =
                    unsafe { retry::raw::Send::attempt(write, file) }
                {
                    owner.remove();
                    vacant.push(E::sent(key, result));
                    return;
                }
            }
            Kind::Connect => match self.poll.execute(
                || <Data<C> as retry::raw::Send<C>>::connected(file),
                |errno| P::Failure::system(C::SOCKET_ERROR, errno),
            ) {
                ControlFlow::Continue(retry::Attempt::Blocked(_)) => {}
                ControlFlow::Continue(retry::Attempt::Ready(result)) => {
                    owner.remove();
                    vacant.push(E::connected(key, result));
                    return;
                }
                ControlFlow::Break(()) => {
                    owner.remove();
                    return;
                }
            },
        }
        match self
            .poll
            .execute(|| self.files.write(record.file), P::Failure::from)
        {
            ControlFlow::Continue(Some(interest)) => interest.arm(output::ARM, key.into()),
            ControlFlow::Continue(None) => {
                vacant.push(owner.remove().rejected(Errno::BAD_DESCRIPTOR))
            }
            ControlFlow::Break(()) => {
                owner.remove();
            }
        }
    }

    /// # Safety
    /// The bytes or message header and all pointees in `write` must remain valid
    /// for native reads until completion or quiescence.
    pub unsafe fn send(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::raw::Slots>::Physical,
        write: Data<C>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let (socket, file) = match Self::file(self.files, self.poll, slot, C::SEND) {
            ControlFlow::Continue(file) => file,
            ControlFlow::Break(()) => return,
        };
        // SAFETY: the caller retains the submitted input and every message pointee.
        match unsafe { retry::raw::Send::attempt(&write, socket) } {
            retry::Attempt::Ready(result) => vacant.push(E::sent(key, result)),
            retry::Attempt::Blocked(errno) => {
                Self::insert(self.state, file, key, Kind::Data(write), errno, vacant);
            }
        }
    }
}
