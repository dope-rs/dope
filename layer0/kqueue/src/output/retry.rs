use std::{
    marker::PhantomData,
    ops::ControlFlow,
    os::fd::{self, AsFd as _},
};

use crate::Count;
use crate::{
    Backend,
    output::{
        ARM,
        state::{Kind, State},
    },
    store::{done::Vacancy, table::Files},
};
use crate::{
    reactor::{ready::acquire, retry, watch::Poll},
    table::change,
};
use dope_sys::{
    Errno,
    io::{
        reactor::ready,
        socket::{self, Socket as _},
    },
    table::change::{Filter, Index},
};

pub struct Retry<'a, C: retry::Context, E, F> {
    pub(crate) files: &'a mut Files<C::Slots>,
    pub(crate) state: &'a mut State<C>,
    pub(crate) poll: &'a mut Poll<C::Slots, F>,
    pub(crate) event: PhantomData<fn() -> E>,
}

impl<'a, C, E, F> Retry<'a, C, E, F>
where
    C: retry::Context + 'a,
    C::Key: 'a,
    E: retry::Complete<C>,
    F: ready::Failure<
            Operation = (),
            Index = <C::Slots as change::Slots>::Index,
            Missing = <C::Slots as crate::table::Slots>::Missing,
        >,
{
    pub fn new(
        files: &'a mut Files<C::Slots>,
        state: &'a mut State<C>,
        poll: &'a mut Poll<C::Slots, F>,
    ) -> Self {
        Self {
            files,
            state,
            poll,
            event: PhantomData,
        }
    }

    pub(crate) fn take_fd(&mut self, fd: fd::RawFd) -> ControlFlow<(), Option<C::Key>> {
        if self.poll.is_failed() {
            return ControlFlow::Break(());
        }
        let Some(owner) = self.state.occupied_fd(fd) else {
            return ControlFlow::Continue(None);
        };
        match self.files.tracked::<{ libc::EVFILT_WRITE }>(owner.file()) {
            Ok(Some(file)) => file.discard(),
            Ok(None) => {}
            Err(error) => {
                self.poll.fail(error.into());
                return ControlFlow::Break(());
            }
        }
        ControlFlow::Continue(Some(owner.row.into_inner().key))
    }

    pub(crate) fn connect(
        &mut self,
        key: C::Key,
        addr: socket::Deferred<<C::Slots as change::Slots>::Physical>,
        vacant: Vacancy<'_, E>,
    ) {
        let Some((socket, file)) = acquire(self.files, self.poll, addr.slot()) else {
            return;
        };
        let errno = match addr.apply::<Backend, Errno, true>(socket) {
            Ok(()) => {
                vacant.push(E::connected(key, Ok(())));
                return;
            }
            Err(errno) => errno,
        };
        if errno == Errno::IN_PROGRESS || errno.is_block() {
            self.state.insert(file, key, Kind::Connect, errno, vacant);
            return;
        }
        vacant.push(E::connected(key, Err(errno)));
    }

    pub(crate) fn shutdown(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        vacant: Vacancy<'_, E>,
    ) {
        let result = match self.files.borrow(slot) {
            Some(file) => Backend::shutdown(file, socket::How::WRITE),
            None => Err(Errno::BAD_DESCRIPTOR),
        };
        let result = result.map(|()| Count::exact::<0>());
        vacant.push(E::sent(key, result));
    }

    pub fn dispatch(&mut self, key: C::Key, error: Option<Errno>, vacant: Vacancy<'_, E>) {
        if self.poll.is_failed() {
            return;
        }
        let Some(owner) = self.state.occupied(key) else {
            return;
        };
        if let Some(errno) = error {
            vacant.push(owner.row.into_inner().rejected(errno));
            return;
        }
        let record = owner.row.get();
        let file = match self.files.try_socket(record.file) {
            Ok(file) => file.as_fd(),
            Err(cause) => {
                self.poll.fail(F::missing((), cause));
                owner.row.into_inner();
                return;
            }
        };
        let event = 'ready: {
            match &record.kind {
                Kind::Data(write) => {
                    if let retry::Attempt::Ready(result) = retry::Attempt::send(write, file) {
                        break 'ready E::sent(key, result);
                    }
                }
                Kind::Connect => {
                    if let retry::Attempt::Ready(result) = retry::Attempt::connected(file) {
                        break 'ready E::connected(key, result);
                    }
                }
            }
            if let Some(interest) = self
                .files
                .edit()
                .interest::<{ libc::EVFILT_WRITE }>(record.file)
            {
                interest.arm(ARM, key.into());
            } else {
                let error = Index::new(record.file.slot().into(), Filter::Write);
                self.poll.fail(error.into());
                owner.row.into_inner();
            }
            return;
        };
        owner.row.into_inner();
        vacant.push(event);
    }

    pub fn send(
        &mut self,
        key: C::Key,
        slot: <C::Slots as change::Slots>::Physical,
        write: socket::Pending<C::Hold>,
        vacant: Vacancy<'_, E>,
    ) {
        let Some((socket, file)) = acquire(self.files, self.poll, slot) else {
            return;
        };
        match retry::Attempt::send(&write, socket) {
            retry::Attempt::Ready(result) => vacant.push(E::sent(key, result)),
            retry::Attempt::Blocked(errno) => {
                self.state
                    .insert(file, key, Kind::Data(write), errno, vacant);
            }
        }
    }
}
