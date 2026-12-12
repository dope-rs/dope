mod retain;

use std::{
    array, marker, mem, ops,
    os::fd::{AsRawFd, BorrowedFd},
    ptr,
    sync::atomic,
};

use dope_sys::{
    engine::{
        admit::{self, Context},
        register::Source,
    },
    io::{
        reactor::{Full, complete, submit::Poll as _},
        request,
        socket::{self, option},
    },
    kernel,
    table::token::{Codec, host},
};
use o3::{
    base::num::bounded,
    buffer::bytes::{self, bounded::Value},
    depot::capacity,
};

use crate::{
    Backend, driver::poll, error,
    reactor::{
        op::{self, files, sockets},
        ring,
        ring::enter,
        sq::{self, entry::Command},
    },
};

pub struct Queue<'a, T>(&'a mut State, marker::PhantomData<fn(T) -> T>);

#[must_use = "reserved submission capacity must be prepared or released"]
pub struct Vacancy<'queue, T>(&'queue mut State, marker::PhantomData<fn(T) -> T>);

#[must_use = "reserved submission capacity must be initialized or released"]
pub struct Reservation<'queue, T, const N: usize> {
    queue: Queue<'queue, T>,
    count: capacity::Limit<N>,
}

#[must_use = "prepared submission entries must be pushed or released"]
pub struct Prepared<'queue, 'entries, E, const N: usize> {
    state: &'queue mut State,
    entries: &'entries [E; N],
}

#[derive(Debug)]
struct Cursor {
    head: u32,
    tail: u32,
    published_tail: u32,
}

#[derive(Debug)]
pub(crate) struct State {
    head: ptr::NonNull<atomic::AtomicU32>,
    tail: ptr::NonNull<atomic::AtomicU32>,
    flags: ptr::NonNull<atomic::AtomicU32>,
    entries: ptr::NonNull<sq::Entry>,
    axis: ring::Axis,
    cursor: Cursor,
}

impl<'queue, T> Queue<'queue, T> {
    pub(crate) const fn new(state: &'queue mut State) -> Self {
        Self(state, marker::PhantomData)
    }

    pub(crate) fn try_take(self) -> Result<Vacancy<'queue, T>, sq::Pending> {
        self.0.refresh_head();
        let pending = self.0.pending();
        if pending.0.get() == self.0.axis.entries().get() {
            return Err(pending);
        }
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

impl<'queue, T: complete::raw::Token> Queue<'queue, T> {
    /// Publishes every locally appended SQE and refreshes the cached kernel
    /// head. Normal submission does this through `Ring::enter`; callers only
    /// need this method when retrying a locally full queue without entering.
    pub fn refresh(&mut self) {
        self.0.publish();
    }

    pub fn len(&self) -> bounded::raw::U32<0, { u32::MAX }> {
        self.0.pending().into()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn try_one(self) -> Result<Vacancy<'queue, T>, Full> {
        if !self.0.has_capacity(capacity::Limit::<1>::fixed::<1>()) {
            return Err(Full);
        }
        Ok(Vacancy(self.0, marker::PhantomData))
    }

    pub fn try_acquire(self) -> Result<Vacancy<'queue, T>, Full> {
        match self.try_take() {
            Ok(vacancy) => Ok(vacancy),
            Err(_) => Err(Full),
        }
    }

    pub fn try_reserve<const N: usize>(
        self,
        count: capacity::Limit<N>,
    ) -> Result<Reservation<'queue, T, N>, Full> {
        if !self.0.has_capacity(count) {
            return Err(Full);
        }
        Ok(Reservation { queue: self, count })
    }

    pub fn prepare<'entries, const N: usize>(
        self,
        entries: &'entries [sq::Owned<T>; N],
    ) -> Result<Prepared<'queue, 'entries, sq::Owned<T>, N>, Full> {
        let count = capacity::Limit::<N>::fixed::<N>();
        if !self.0.has_capacity(count) {
            return Err(Full);
        }
        Ok(Prepared {
            state: self.0,
            entries,
        })
    }
}

impl<T: complete::raw::Token> Vacancy<'_, T> {
    pub fn cancel<const ALL: bool>(self, target: T, complete: T) {
        self.0.entry().cancel::<ALL, _>(target, complete);
        self.0.advance();
    }

    fn push_send(
        self,
        fd: sq::Descriptor,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        token: T,
    ) {
        self.0.entry().send(fd, input, token);
        self.0.advance();
    }
}

impl<'queue, T: complete::raw::Token> Vacancy<'queue, T> {
    pub fn push_owned(self, entry: sq::Entry, token: T) {
        *self.0.entry() = entry.with_token(token);
        self.0.advance();
    }

    /// # Safety
    /// Every encoded address must remain live through terminal completion or quiescence.
    pub unsafe fn push<'resources>(self, entry: sq::Borrowed<'resources>, token: T) {
        self.push_owned(entry.0, token);
    }

    /// # Safety
    /// Every encoded address must remain live through terminal completion or quiescence.
    pub unsafe fn borrow<'entries, 'resources>(
        self,
        entry: &'entries sq::Submit<'resources, T>,
    ) -> Prepared<'queue, 'entries, sq::Submit<'resources, T>, 1> {
        Prepared::one(self.0, entry)
    }

    pub fn prepare<'entries>(
        self,
        entry: &'entries sq::Owned<T>,
    ) -> Prepared<'queue, 'entries, sq::Owned<T>, 1> {
        Prepared::one(self.0, entry)
    }
}

impl<'queue, 'entries, E> Prepared<'queue, 'entries, E, 1> {
    fn one(state: &'queue mut State, entry: &'entries E) -> Self {
        Self {
            state,
            entries: array::from_ref(entry),
        }
    }
}

impl<E, const N: usize> Prepared<'_, '_, E, N> {
    pub fn push(self) {
        self.state.push(self.entries);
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
    assert!(
        mem::size_of::<Prepared<'static, 'static, sq::Owned<()>, 7>>()
            == 2 * mem::size_of::<usize>()
    );
};

impl State {
    /// # Safety
    /// The control fields and `axis.entries()` SQEs must belong to the same live ring.
    /// Both mappings must outlive this issuer and its outstanding operations.
    pub(crate) unsafe fn new(
        axis: ring::Axis,
        [head, tail]: [ptr::NonNull<atomic::AtomicU32>; 2],
        flags: ptr::NonNull<atomic::AtomicU32>,
        entries: ptr::NonNull<sq::Entry>,
    ) -> Self {
        let head_at = unsafe { head.as_ref().load(atomic::Ordering::Acquire) };
        let tail_at = unsafe { tail.as_ref().load(atomic::Ordering::Relaxed) };
        Self {
            head,
            tail,
            flags,
            entries,
            axis,
            cursor: Cursor {
                head: head_at,
                tail: tail_at,
                published_tail: tail_at,
            },
        }
    }

    /// The kernel cannot advance past the last published tail.
    fn refresh_head(&mut self) {
        if self.cursor.head != self.cursor.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            self.cursor.head = unsafe { self.head.as_ref() }.load(atomic::Ordering::Acquire);
        }
    }

    pub(crate) fn publish(&mut self) {
        self.refresh_head();
        if self.cursor.tail != self.cursor.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            unsafe { self.tail.as_ref() }.store(self.cursor.tail, atomic::Ordering::Release);
            self.cursor.published_tail = self.cursor.tail;
        }
    }

    pub(crate) fn pending(&self) -> sq::Pending {
        sq::Pending::from_raw(self.cursor.tail.wrapping_sub(self.cursor.head))
    }

    fn is_empty(&self) -> bool {
        self.cursor.tail == self.cursor.head
    }

    fn has_capacity<const N: usize>(&self, required: capacity::Limit<N>) -> bool {
        let pending: bounded::raw::U32<0, { u32::MAX }> = self.pending().into();
        self.axis.entries().get() - pending.get() >= required.count().get()
    }

    /// Samples kernel-owned flags for this single-issuer ring.
    pub(crate) fn flags(&self) -> u32 {
        // SAFETY: construction binds this atomic to the live SQ ring mapping.
        unsafe { self.flags.as_ref() }.load(atomic::Ordering::Acquire)
    }

    fn push<E, const N: usize>(&mut self, entries: &[E; N]) {
        const { assert!(mem::size_of::<E>() == mem::size_of::<sq::Entry>()) };
        const { assert!(mem::align_of::<E>() == mem::align_of::<sq::Entry>()) };
        let start = (self.cursor.tail & self.axis.mask()) as usize;
        let first = if N == 1 {
            1
        } else {
            N.min(self.axis.entries().get() as usize - start)
        };
        // SAFETY: the aggregate capacity check reserves both destination
        // spans, mapped SQEs cannot alias the caller-owned source slice, and
        // `first` bounds both regions. copy_nonoverlapping lets the compiler
        // select the target's optimal fixed-size or vectorized bulk copy.
        unsafe {
            ptr::copy_nonoverlapping(
                entries.as_ptr().cast::<sq::Entry>(),
                self.entries.as_ptr().add(start),
                first,
            );
        }
        let rest = N - first;
        if rest != 0 {
            // SAFETY: the remaining reserved slots wrap exactly once to the
            // start of the power-of-two SQ mapping and do not overlap source.
            unsafe {
                ptr::copy_nonoverlapping(
                    entries.as_ptr().add(first).cast::<sq::Entry>(),
                    self.entries.as_ptr(),
                    rest,
                );
            }
        }
        self.cursor.tail = self
            .cursor
            .tail
            .wrapping_add(capacity::Limit::<N>::fixed::<N>().count().get());
    }

    fn entry(&mut self) -> &mut sq::Entry {
        let index = (self.cursor.tail & self.axis.mask()) as usize;
        // SAFETY: the exact one-slot reservation and ring mask prove this slot
        // is free and in bounds. Publication follows complete initialization.
        unsafe { &mut *self.entries.as_ptr().add(index) }
    }

    fn advance(&mut self) {
        self.cursor.tail = self.cursor.tail.wrapping_add(1);
    }
}

impl<T: complete::raw::Token, const N: usize> Reservation<'_, T, N> {
    #[doc = "# Safety\nMatch the reserved options and keep the slot, token and pinned values valid through all completions."]
    pub unsafe fn submit(
        self,
        values: &mut [libc::c_int; N],
        mut options: impl option::Cursor,
        slot: sq::Fixed,
        token: T,
    ) {
        let Self { queue, count } = self;
        for value in values.iter_mut().take(count.get()) {
            let entry = Self::option(slot, options.pop(), value, token);
            queue.0.push(array::from_ref(&entry));
        }
    }
}

impl<T: complete::raw::Token, const N: usize> Reservation<'_, T, N> {
    fn option<'a>(
        slot: sq::Fixed,
        step: impl option::Step,
        value: &'a mut libc::c_int,
        token: T,
    ) -> sq::Submit<'a, T> {
        let (kind, linked) = match step.kind() {
            ops::ControlFlow::Continue(kind) => (kind, true),
            ops::ControlFlow::Break(kind) => (kind, false),
        };
        *value = step.value().raw();
        let entry = sockets::set_option(slot, kind, value).user_data(token);
        if linked {
            entry.flags(sq::Flags::LINK)
        } else {
            entry
        }
    }
}

use crate::reactor::buffers::GROUP;
type Slot<C> = <<C as Context>::Inputs as request::Context>::Target;

impl<C, T> admit::Guard<C> for Vacancy<'_, T>
where
    C: admit::Context<Native = Backend>,
    T: Codec,
    T::Context: host::Context<Key = C::Key>,
{
    fn socket(
        self,
        slot: <C::Inputs as request::Context>::Outbound,
        domain: socket::Domain,
        key: C::Key,
    ) {
        let entry = sq::Entry::socket(sq::Fixed::new(slot.into()), domain);
        self.push_owned(entry, T::flight(key));
    }

    fn accept_multi(self, listener: <C::Inputs as request::Context>::Target, key: C::Key) {
        let listener = <Backend as request::Source<C::Inputs>>::target(listener);
        self.push_owned(sockets::accept::<true, true>(listener), T::flight(key));
    }

    fn recv(self, slot: Slot<C>, key: C::Key) {
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        self.push_owned(
            sq::Entry::recv::<GROUP>(sq::Descriptor::Fixed(slot)),
            T::flight(key),
        );
    }

    fn recv_msg(self, fd: &<C::Inputs as request::Context>::Datagram<'_>, key: C::Key) {
        let slot = Slot::<C>::from(fd);
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        self.push_owned(sq::Entry::recv_msg::<GROUP>(slot), T::flight(key));
    }

    fn shutdown(self, slot: Slot<C>, key: C::Key) {
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        self.push_owned(
            sockets::shutdown(sq::Descriptor::Fixed(slot), socket::How::WRITE),
            T::flight(key),
        );
    }
}

impl<T: Codec> Vacancy<'_, T> {
    /// # Safety
    /// The generation retains this descriptor through native quiescence.
    pub unsafe fn arm(self, source: Source<'_>) {
        let entry = poll::Poll::new(source, T::shutdown());
        // SAFETY: the retained source outlives this submission and its completion.
        unsafe { self.borrow(entry.entry()) }.push();
    }

    fn read(
        self,
        fd: BorrowedFd<'_>,
        output: Value<&mut [mem::MaybeUninit<u8>]>,
        offset: u64,
        flags: sq::Flags,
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

    fn push_file(self, code: op::Code, fd: i32, flags: sq::Flags, token: T, command: Command) {
        self.0.entry().file(code, fd, flags, token, command);
        self.0.advance();
    }
}
