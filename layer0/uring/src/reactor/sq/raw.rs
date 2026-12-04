use std::{array, marker, mem, ops, ptr, sync::atomic};

use dope_sys::{
    engine::admit::{self, Context},
    io::{
        self,
        reactor::{Full, complete, submit},
        request,
        socket::{self, addr, option, option::tuning},
    },
    kernel,
    memory::buffer::provided,
    table::token::{Codec, host},
};
use o3::{base::num::bounded, buffer::bytes, depot::capacity};

use crate::{
    Backend, error,
    reactor::{
        op::{self, buffers, messages, sockets},
        ring, sq,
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

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(crate) struct Word(u64);

impl Word {
    pub(crate) fn encode<T: complete::raw::Token>(token: T) -> Self {
        const { assert!(mem::size_of::<T>() == mem::size_of::<u64>()) };
        const { assert!(mem::align_of::<T>() <= mem::align_of::<u64>()) };
        // SAFETY: the trait contract proves the source is eight initialized bytes.
        Self(unsafe { ptr::from_ref(&token).cast::<u64>().read_unaligned() })
    }

    pub(crate) fn decode<T: complete::raw::Token>(self) -> T {
        const { assert!(mem::size_of::<T>() == mem::size_of::<u64>()) };
        const { assert!(mem::align_of::<T>() <= mem::align_of::<u64>()) };
        // SAFETY: the trait contract admits every 64-bit representation.
        unsafe { ptr::from_ref(&self.0).cast::<T>().read_unaligned() }
    }

    pub(crate) const fn new(raw: u64) -> Self {
        Self(raw)
    }

    pub(crate) const fn get(self) -> u64 {
        self.0
    }
}

const _: () = {
    assert!(mem::size_of::<Word>() == mem::size_of::<u64>());
    assert!(mem::align_of::<Word>() == mem::align_of::<u64>());
};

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
        // SAFETY: construction binds this atomic to the live ring mapping.
        let head = unsafe { self.0.head.as_ref() }.load(atomic::Ordering::Acquire);
        let pending = self.0.cursor.tail.wrapping_sub(head);
        if pending == self.0.axis.entries().get() {
            return Err(sq::Pending::from_raw(pending));
        }
        self.0.cursor.head = head;
        Ok(Vacancy(self.0, marker::PhantomData))
    }

    /// Retains this queue through the commit decision; Idle proves zero pending SQEs.
    /// The exclusive owner and nonzero ring size preserve its first vacancy.
    pub(crate) fn try_idle(
        self,
        binding: ring::ffi::Binding<'queue>,
    ) -> Result<Option<Vacancy<'queue, T>>, kernel::Errno<error::Enter>> {
        use dope_sys::ring::enter::{Enter as _, Progress};

        let progress = ring::Enter::<T>::new(&mut *self.0, binding).try_commit()?;
        Ok(match progress {
            Progress::Idle => Some(Vacancy(self.0, marker::PhantomData)),
            Progress::Entered => None,
        })
    }
}

impl<'queue, T: complete::raw::Token> submit::Queue<'queue, T> for Queue<'queue, T> {
    type Owned = sq::Owned<T>;
    type Vacancy = Vacancy<'queue, T>;
    type Reserved<const N: usize> = Reservation<'queue, T, N>;
    type Prepared<'e, E: 'e, const N: usize> = Prepared<'queue, 'e, E, N>;

    /// Publishes every locally appended SQE and refreshes the cached kernel
    /// head. Normal submission does this through `Ring::enter`; callers only
    /// need this method when retrying a locally full queue without entering.
    fn refresh(&mut self) {
        self.0.publish();
    }

    fn len(&self) -> bounded::raw::U32<0, { u32::MAX }> {
        self.0.pending().into()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn try_one(self) -> Result<Vacancy<'queue, T>, Full> {
        if !self.0.has_capacity(capacity::Limit::<1>::fixed::<1>()) {
            return Err(Full);
        }
        Ok(Vacancy(self.0, marker::PhantomData))
    }

    fn try_acquire(self) -> Result<Vacancy<'queue, T>, Full> {
        match self.try_take() {
            Ok(vacancy) => Ok(vacancy),
            Err(_) => Err(Full),
        }
    }

    fn try_reserve<const N: usize>(
        self,
        count: capacity::Limit<N>,
    ) -> Result<Reservation<'queue, T, N>, Full> {
        if !self.0.has_capacity(count) {
            return Err(Full);
        }
        Ok(Reservation { queue: self, count })
    }

    fn prepare<'entries, const N: usize>(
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

    unsafe fn write(self, opcode: op::Code, slot: sq::Fixed, token: T, address: u64, length: u32) {
        let mut entry = sq::Entry::new(opcode, sq::Descriptor::Fixed(slot));
        let fields = entry.fields();
        fields.command.address = address;
        fields.command.length = length;
        fields.command.options = libc::MSG_NOSIGNAL.unsigned_abs();
        // SAFETY: the host retains this buffer or complete message graph.
        unsafe { submit::raw::Vacancy::push(self, sq::Borrowed::new(entry), token) };
    }
}

impl<C, T> admit::raw::Retain<C> for Vacancy<'_, T>
where
    C: Context<Native = Backend, Key = <T::Context as host::Context>::Key>,
    T: Codec,
{
    unsafe fn send(
        self,
        slot: sq::Fixed,
        input: bytes::Prefix<'_, { i32::MAX as usize }>,
        key: C::Key,
    ) {
        let bytes = input.as_slice();
        let address = bytes.as_ptr() as u64;
        let length = bytes.len() as u32;
        // SAFETY: the host retains the bytes through terminal completion.
        unsafe { self.write(buffers::SEND, slot, T::flight(key), address, length) };
    }

    unsafe fn send_msg<'a>(self, slot: sq::Fixed, message: impl io::raw::Message<'a>, key: C::Key) {
        let address = ptr::from_ref(message.header()) as u64;
        // SAFETY: the host retains the complete immutable message graph.
        unsafe { self.write(messages::SEND, slot, T::flight(key), address, 1) };
    }

    unsafe fn accept(self, listener: sq::Fixed, peer: &mut addr::Storage, key: C::Key) {
        let (address, length) = peer.prepare();
        let mut entry = sockets::accept(listener);
        let fields = entry.fields();
        fields.command.address = ptr::from_mut(address) as u64;
        fields.command.offset = (ptr::from_mut(length) as u64).to_ne_bytes();
        // SAFETY: the host retains both exclusive outputs through completion.
        unsafe { submit::raw::Vacancy::push(self, sq::Borrowed::new(entry), T::flight(key)) };
    }

    unsafe fn connect(self, slot: sq::Fixed, address: addr::Addr<'_>, key: C::Key) {
        // SAFETY: the host retains the address through this flight.
        let request = unsafe { crate::raw::Deferred::new(slot, address) };
        request.submit(self, T::flight(key));
    }

    unsafe fn file(self, request: sq::Borrowed<'_>, key: C::Key) {
        // SAFETY: the host retains every encoded file borrow through this flight's completion.
        unsafe { submit::raw::Vacancy::push(self, request, T::flight(key)) };
    }
}

impl<'queue, T: complete::raw::Token> submit::raw::Vacancy<'queue, T> for Vacancy<'queue, T> {
    type Entry = sq::Entry;
    type Owned = sq::Owned<T>;
    type Borrowed<'r> = sq::Borrowed<'r>;
    type Submit<'r> = sq::Submit<'r, T>;
    type Prepared<'e, E: 'e> = Prepared<'queue, 'e, E, 1>;

    fn push_owned(self, entry: sq::Entry, token: T) {
        *self.0.entry() = entry.with_token(token);
        self.0.advance();
    }

    /// # Safety
    /// Every encoded address must remain live through terminal completion or quiescence.
    unsafe fn push<'resources>(self, entry: sq::Borrowed<'resources>, token: T) {
        self.push_owned(entry.0, token);
    }

    /// # Safety
    /// Every encoded address must remain live through terminal completion or quiescence.
    unsafe fn borrow<'entries, 'resources>(
        self,
        entry: &'entries Self::Submit<'resources>,
    ) -> Self::Prepared<'entries, Self::Submit<'resources>> {
        Prepared::one(self.0, entry)
    }

    fn prepare<'entries>(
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

impl<E, const N: usize> submit::Ready for Prepared<'_, '_, E, N> {
    fn push(self) {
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

    pub(crate) fn publish(&mut self) {
        if self.cursor.tail != self.cursor.published_tail {
            // SAFETY: construction binds this atomic to the live ring mapping.
            unsafe { self.tail.as_ref() }.store(self.cursor.tail, atomic::Ordering::Release);
            self.cursor.published_tail = self.cursor.tail;
        }
        // SAFETY: construction binds both atomics to this live ring mapping.
        self.cursor.head = unsafe { self.head.as_ref() }.load(atomic::Ordering::Acquire);
    }

    pub(crate) fn pending(&self) -> sq::Pending {
        sq::Pending::from_raw(self.cursor.tail.wrapping_sub(self.cursor.head))
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.cursor.tail == self.cursor.head
    }

    pub(crate) fn has_capacity<const N: usize>(&self, required: capacity::Limit<N>) -> bool {
        let pending: bounded::raw::U32<0, { u32::MAX }> = self.pending().into();
        self.axis.entries().get() - pending.get() >= required.count().get()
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

    /// Samples kernel-owned flags for this single-issuer ring.
    pub(crate) fn flags(&self) -> u32 {
        // SAFETY: construction binds this atomic to the live SQ ring mapping.
        unsafe { self.flags.as_ref() }.load(atomic::Ordering::Acquire)
    }
}

impl<T: complete::raw::Token, const N: usize> tuning::raw::Chain<T, N> for Reservation<'_, T, N> {
    type Target = sq::Fixed;

    unsafe fn submit(
        self,
        values: &mut [libc::c_int; N],
        mut options: impl option::Cursor,
        slot: Self::Target,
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

const GROUP: u16 = <Backend as provided::Source>::PROVIDED;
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
        submit::raw::Vacancy::push_owned(self, entry, T::flight(key));
    }

    fn accept_multi(self, listener: <C::Inputs as request::Context>::Target, key: C::Key) {
        let listener = <Backend as request::Source<C::Inputs>>::target(listener);
        submit::raw::Vacancy::push_owned(self, sq::Entry::accept_multi(listener), T::flight(key));
    }

    fn recv(self, slot: Slot<C>, key: C::Key) {
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        submit::raw::Vacancy::push_owned(self, sq::Entry::recv::<GROUP>(slot), T::flight(key));
    }

    fn recv_msg(self, fd: &<C::Inputs as request::Context>::Datagram<'_>, key: C::Key) {
        let slot = Slot::<C>::from(fd);
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        submit::raw::Vacancy::push_owned(self, sq::Entry::recv_msg::<GROUP>(slot), T::flight(key));
    }

    fn shutdown(self, slot: Slot<C>, key: C::Key) {
        let slot = <Backend as request::Source<C::Inputs>>::target(slot);
        submit::raw::Vacancy::push_owned(
            self,
            sockets::shutdown(slot, socket::How::WRITE),
            T::flight(key),
        );
    }
}
