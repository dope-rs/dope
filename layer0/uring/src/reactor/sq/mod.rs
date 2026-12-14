use std::{
    array,
    cell::Cell,
    convert::Infallible,
    marker, mem, ops,
    os::fd::{self, AsRawFd, BorrowedFd},
    ptr,
    sync::atomic,
};

use dope_sys::{
    engine::{self, admit, register},
    io::{
        reactor::{Full, complete, submit::Slot},
        socket::{
            self, msg,
            option::{self, Step as _},
        },
    },
    kernel,
};
use o3::{
    base::num::bounded,
    buffer::{bytes::bounded::Value, write},
    depot::capacity,
};

use crate::{
    Backend, error,
    reactor::{
        op::{self, buffers, controls, files, messages, sockets},
        ring,
        ring::enter,
    },
};

pub(crate) use borrowed::Borrowed;
use entry::Command;
pub(crate) use entry::Entry;
pub(crate) use flags::Flags;
pub(crate) use owned::Owned;
pub use prepared::Prepared;

mod borrowed;
mod entry;
mod flags;
mod owned;
mod prepared;
mod sealed;
pub(crate) use sealed::State;

type Setup = ring::ffi::Mapped<(*const atomic::AtomicU32, ptr::NonNull<Entry>)>;

/// Number of submission entries currently pending in the queue.
#[derive(Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
#[repr(transparent)]
pub(crate) struct Pending(bounded::raw::U32<0, { u32::MAX }>);

impl From<Pending> for bounded::raw::U32<0, { u32::MAX }> {
    fn from(value: Pending) -> Self {
        value.0
    }
}

impl Pending {
    pub(crate) const fn from_raw(raw: u32) -> Self {
        Self(bounded::raw::U32::clamp(raw as usize))
    }

    pub(crate) const fn is_zero(self) -> bool {
        self.0.get() == 0
    }
}

pub(crate) enum Descriptor {
    File(fd::RawFd),
    Fixed(Slot),
}

impl From<fd::BorrowedFd<'_>> for Descriptor {
    fn from(fd: fd::BorrowedFd<'_>) -> Self {
        Self::File(fd::AsRawFd::as_raw_fd(&fd))
    }
}

impl Descriptor {
    fn encode(self) -> (i32, Flags) {
        match self {
            Self::File(raw) => (raw, Flags::NONE),
            Self::Fixed(slot) => (slot.index() as i32, Flags::FIXED_FILE),
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Pending>() == mem::size_of::<u32>());
    assert!(mem::align_of::<Pending>() == mem::align_of::<u32>());
};

pub struct Queue<'a, T>(&'a mut State, marker::PhantomData<fn(T) -> T>);

#[must_use = "reserved submission capacity must be prepared or released"]
pub struct Vacancy<'queue, T>(&'queue mut State, marker::PhantomData<fn(T) -> T>);

#[must_use = "reserved submission capacity must be initialized or released"]
pub struct Reservation<'queue, T, const N: usize> {
    queue: Queue<'queue, T>,
    count: capacity::Limit<N>,
}

impl<'queue, T> Queue<'queue, T> {
    pub(crate) const fn new(state: &'queue mut State) -> Self {
        Self(state, marker::PhantomData)
    }

    pub(crate) fn try_take(self) -> Result<Vacancy<'queue, T>, Pending> {
        self.0.try_refresh()?;
        Ok(Vacancy(self.0, marker::PhantomData))
    }

    /// Retains this queue through the commit decision; Idle proves zero pending SQEs.
    /// The exclusive owner and nonzero ring size preserve its first vacancy.
    pub(crate) fn try_idle(
        self,
        binding: ring::ffi::Binding<'queue>,
    ) -> Result<Option<Vacancy<'queue, T>>, kernel::Errno<error::Enter>> {
        use dope_sys::ring::enter::Progress;

        let progress = enter::Enter::<T>::new(&mut *self.0, binding).try_commit()?;
        Ok(match progress {
            Progress::Idle => Some(Vacancy(self.0, marker::PhantomData)),
            Progress::Entered => None,
        })
    }
}

impl<'queue, T: complete::Token> Queue<'queue, T> {
    /// Publishes every locally appended SQE and refreshes the cached kernel
    /// head. Normal submission does this through `Ring::enter`; callers only
    /// need this method when retrying a locally full queue without entering.
    pub fn refresh(&mut self) {
        self.0.publish();
    }

    pub fn len(&self) -> bounded::raw::U32<0, { u32::MAX }> {
        self.0.pending().into()
    }
}

impl<'queue, T: complete::Token> engine::Queue<'queue, T> for Queue<'queue, T> {
    type Reject = Infallible;
    type Vacancy = Vacancy<'queue, T>;
    type Chain<const N: usize> = Reservation<'queue, T, N>;
    type Entry = Owned<T>;
    type Retirement = ();

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn try_one(self) -> Result<Vacancy<'queue, T>, admit::Error<Self::Reject>> {
        if !self.0.has_capacity(capacity::Limit::<1>::fixed::<1>()) {
            return Err(Full.into());
        }
        Ok(Vacancy(self.0, marker::PhantomData))
    }

    fn try_acquire(self) -> Result<Vacancy<'queue, T>, admit::Error<Self::Reject>> {
        match self.try_take() {
            Ok(vacancy) => Ok(vacancy),
            Err(_) => Err(Full.into()),
        }
    }

    fn try_reserve<const N: usize>(
        self,
        count: capacity::Limit<N>,
    ) -> Result<Reservation<'queue, T, N>, admit::Error<Self::Reject>> {
        if !self.0.has_capacity(count) {
            return Err(Full.into());
        }
        Ok(Reservation { queue: self, count })
    }

    fn try_push<const N: usize>(
        self,
        entries: &[Owned<T>; N],
    ) -> Result<(), admit::Error<Self::Reject>> {
        self.prepare(entries)?.push();
        Ok(())
    }
}

impl<'queue, T: complete::Token> Queue<'queue, T> {
    pub fn prepare<'entries, const N: usize>(
        self,
        entries: &'entries [Owned<T>; N],
    ) -> Result<Prepared<'queue, 'entries, T, N>, Full> {
        let count = capacity::Limit::<N>::fixed::<N>();
        if !self.0.has_capacity(count) {
            return Err(Full);
        }
        Ok(self.0.prepare(entries))
    }
}

impl<'queue, T: complete::Token> Vacancy<'queue, T> {
    fn push_send(self, fd: Descriptor, input: Value<&[u8]>, token: T) {
        let bytes = input.as_slice();
        self.output(
            fd,
            buffers::SEND,
            bytes.as_ptr() as u64,
            bytes.len() as u32,
            token,
        );
    }

    fn push_msg(self, fd: Descriptor, msg: msg::Message<'_>, token: T) {
        self.output(
            fd,
            messages::SEND,
            ptr::from_ref(msg.header()) as u64,
            1,
            token,
        );
    }

    fn output(self, fd: Descriptor, code: op::Code, address: u64, length: u32, token: T) {
        let (fd, flags) = fd.encode();
        let command = Command {
            address,
            length,
            options: libc::MSG_NOSIGNAL.unsigned_abs(),
            ..Command::default()
        };
        self.push_file(code, fd, flags, token, command);
    }

    fn shut_write(self, fd: Descriptor, token: T) {
        let (fd, flags) = fd.encode();
        let command = Command {
            length: socket::How::WRITE.raw() as u32,
            ..Command::default()
        };
        self.push_file(sockets::SHUTDOWN, fd, flags, token, command);
    }

    fn push(self, entry: Entry, token: T) {
        let mut slot = State::edit(self);
        *slot.get_mut() = entry.with_token(token);
        slot.advance();
    }

    pub fn poll<const MULTI: bool>(self, source: register::Source<'_>, token: T) {
        let command = Command {
            length: u32::from(MULTI),
            options: controls::options(source.interest),
            ..Command::default()
        };
        self.push_file(
            controls::POLL,
            source.as_raw_fd(),
            Flags::NONE,
            token,
            command,
        );
    }

    pub fn prepare<'entries>(self, entry: &'entries Owned<T>) -> Prepared<'queue, 'entries, T, 1> {
        self.0.prepare(array::from_ref(entry))
    }
}

const _: () = {
    assert!(mem::size_of::<Vacancy<'static, ()>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Result<Vacancy<'static, ()>, Full>>() == mem::size_of::<usize>());
    assert!(mem::size_of::<Reservation<'static, (), 7>>() == 2 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<Option<Reservation<'static, (), 8>>>()
            == mem::size_of::<Reservation<'static, (), 8>>()
    );
    assert!(mem::size_of::<Prepared<'static, 'static, (), 7>>() == 2 * mem::size_of::<usize>());
};

type Values<const N: usize> = [Cell<libc::c_int>; N];

impl<T: complete::Token, const N: usize> admit::Chain<T, N> for Reservation<'_, T, N> {
    fn submit(issued: admit::Issued<Self, T, (&Values<N>, impl option::Cursor, Slot)>) {
        let (Self { queue, count }, token, (values, mut options, slot)) = issued.into_parts();
        for value in values.iter().take(count.get()) {
            let step = options.pop();
            let (kind, flags) = match step.kind() {
                ops::ControlFlow::Continue(kind) => (kind, Flags::LINK),
                ops::ControlFlow::Break(kind) => (kind, Flags::NONE),
            };
            value.set(step.value().raw());
            let vacancy = Vacancy(queue.0, marker::PhantomData);
            sockets::set_option(slot, kind, value).push(vacancy, token, flags);
        }
    }
}

use crate::reactor::buffers::GROUP;

impl<C, T> admit::Guard<C> for Vacancy<'_, T>
where
    C: admit::Context<Native = Backend, Key = T>,
    T: complete::Token,
{
    fn socket(self, slot: C::Outbound, domain: socket::Domain, key: C::Key) {
        let entry = Entry::socket(Slot::from_le(slot.into()), domain);
        self.push(entry, key);
    }

    fn accept_multi(self, listener: C::Target, key: C::Key) {
        let listener = Slot::from_le(listener.into());
        self.push(sockets::accept::<true>(listener), key);
    }

    fn recv(self, slot: C::Target, key: C::Key) {
        let slot = Slot::from_le(slot.into());
        self.push(Entry::recv::<GROUP>(Descriptor::Fixed(slot)), key);
    }

    fn recv_msg(self, fd: &C::Datagram<'_>, key: C::Key) {
        let slot = Slot::from_le(C::Target::from(fd).into());
        self.push(Entry::recv_msg::<GROUP>(slot), key);
    }

    fn shutdown(self, slot: C::Target, key: C::Key) {
        let slot = Slot::from_le(slot.into());
        self.shut_write(Descriptor::Fixed(slot), key);
    }
}

impl<T: complete::Token> Vacancy<'_, T> {
    fn read(
        self,
        fd: BorrowedFd<'_>,
        output: Value<&mut write::Output>,
        offset: u64,
        flags: Flags,
        token: T,
    ) {
        let output = output.into_inner();
        self.push_file(
            files::READ,
            fd.as_raw_fd(),
            flags,
            token,
            Command {
                address: output.as_mut_ptr() as u64,
                length: output.len() as u32,
                offset: offset.to_ne_bytes(),
                ..Command::default()
            },
        );
    }

    fn push_file(self, code: op::Code, fd: i32, flags: Flags, token: T, command: Command) {
        let mut slot = State::edit(self);
        slot.get_mut().file(code, fd, flags, token, command);
        slot.advance();
    }
}
