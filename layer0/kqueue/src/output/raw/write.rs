use std::{
    marker::PhantomData,
    ops::ControlFlow,
    os::fd::{self, AsFd as _},
};

use dope_sys::{
    Errno,
    engine::admit,
    io::{
        reactor::{
            Full,
            complete::{self, Vacancy},
            ready::{self, Failure as _},
            retry::{self, Occupied as _, State as _},
        },
        socket::{self, Socket as _, addr},
    },
    table::{
        Files as _,
        change::{self, Interest as _, Write as _},
    },
};
use o3::{base::num::bounded, buffer::bytes::bounded::MAX};

use crate::{
    Backend,
    output::{Data, Kind, Pending, Retry, State},
    store::table::Files,
};

impl<'a, C, E, P> retry::raw::Write<'a, C, E, P> for Retry<'a, C, E, P>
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
    type Files = Files<C::Slots>;
    type Entry = Pending<C>;
    type State = State<Pending<C>>;
    type Send = Data<C>;
    type Failure = P::Failure;

    fn new(files: &'a mut Self::Files, state: &'a mut Self::State, poll: &'a mut P) -> Self {
        Self {
            files,
            state,
            poll,
            event: PhantomData,
        }
    }

    fn try_cancel<F: From<Self::Failure>>(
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
            .map_err(P::Failure::backing)
            .map_err(|cause| admit::Error::Rejected(admit::Cause::Reactor(cause.into())))?;
        let vacant = queue.vacant().ok_or(admit::Error::Full(Full))?;
        if let Some(interest) = interest {
            interest.cancel();
        }
        vacant.push(owner.remove().rejected(Errno::CANCELED));
        Ok(())
    }

    fn take_fd(&mut self, fd: fd::RawFd) -> ControlFlow<(), Option<C::Key>> {
        let Some(owner) = self.state.occupied_fd(fd) else {
            return ControlFlow::Continue(None);
        };
        match self.poll.execute(
            || self.files.write(owner.record().file),
            P::Failure::backing,
        ) {
            ControlFlow::Continue(Some(file)) => file.discard(),
            ControlFlow::Continue(None) => {}
            ControlFlow::Break(()) => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(Some(owner.remove().target))
    }

    fn connect(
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
            let pending = Pending {
                target: key,
                file: file.id(),
                kind: Kind::Connect,
            };
            Self::insert(self.state, file, pending, errno, vacant);
            return;
        }
        vacant.push(E::connected(key, C::connected(Err(errno))));
    }

    fn shutdown(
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

    unsafe fn dispatch(
        &mut self,
        key: C::Key,
        error: Option<Errno>,
        vacant: impl Vacancy<Event = E>,
    ) {
        let Some(pending) = self.state.occupied(key).map(retry::Occupied::remove) else {
            return;
        };
        if let Some(errno) = error {
            vacant.push(pending.rejected(errno));
            return;
        }
        let op = match &pending.kind {
            Kind::Data(_) => C::SEND,
            Kind::Connect => C::CONNECT,
        };
        let file = match self.poll.execute(
            || self.files.try_socket(pending.file),
            |cause| P::Failure::missing(op, cause),
        ) {
            ControlFlow::Continue(file) => file.as_fd(),
            ControlFlow::Break(()) => return,
        };
        match pending.kind {
            Kind::Data(write) => {
                match unsafe { <Data<C> as retry::raw::Send<C>>::attempt(&write, file) } {
                    retry::Attempt::Ready(result) => vacant.push(E::sent(key, result)),
                    retry::Attempt::Blocked(errno) => {
                        self.arm(pending.file, key, Kind::Data(write), errno, vacant)
                    }
                }
            }
            Kind::Connect => {
                let result = match self.poll.execute(
                    || <Data<C> as retry::raw::Send<C>>::connected(file),
                    |errno| P::Failure::system(C::SOCKET_ERROR, errno),
                ) {
                    ControlFlow::Continue(retry::Attempt::Ready(result)) => result,
                    ControlFlow::Continue(retry::Attempt::Blocked(errno)) => {
                        self.arm(pending.file, key, Kind::Connect, errno, vacant);
                        return;
                    }
                    ControlFlow::Break(()) => return,
                };
                vacant.push(E::connected(key, result));
            }
        }
    }

    #[inline(always)]
    unsafe fn send(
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
        match unsafe { <Data<C> as retry::raw::Send<C>>::attempt(&write, socket) } {
            retry::Attempt::Ready(result) => vacant.push(E::sent(key, result)),
            retry::Attempt::Blocked(errno) => {
                let pending = Pending {
                    target: key,
                    file: file.id(),
                    kind: Kind::Data(write),
                };
                Self::insert(self.state, file, pending, errno, vacant);
            }
        }
    }
}
