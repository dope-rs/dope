//! Bounded, owned file operations retained through native completion.

use dope_core::dope_sys::io::reactor::event::{
    Report,
    kind::{self, Sync},
};
use std::{cell, marker, mem, num::NonZero, ops, os::fd::AsFd as _, task};

use dope_core::{
    Backend,
    dope_sys::io::file,
    driver::{
        self, life,
        result::{SubmitCause, SubmitError},
        retained::flight::{self, cancel},
        route::{Identity, indices, lease, table},
        schedule::{self, ready::wake},
        settings::{self, claim, errors},
    },
    executor::{
        self,
        task::{Fiber, context},
    },
    io::{
        fs,
        fs::{metadata, path},
        transfer,
    },
};
use o3::{
    alloc::{self, BoxExt},
    base::num::{Epoch, bounded::Overflow},
    buffer::{self, bytes::bounded, resident, storage},
    depot::queue::indexed::fifo::store,
    mem::{Lease, Rejected, Return, credit, lease::Open},
};

pub mod raw;

const FREE: usize = 0;
const WORK: usize = 1;

/// Exclusive storage carrying its original resident-byte charge.
type Buffer<'d> = storage::Owned<resident::Budget<'d>>;

#[derive(Debug)]
pub struct Release<T>(marker::PhantomData<T>);

impl<T> Default for Release<T> {
    fn default() -> Self {
        Self(marker::PhantomData)
    }
}

impl<T> Return for Release<T> {
    type Item = T;

    fn return_item(self, item: Self::Item) {
        drop(item);
    }
}

/// A read whose nonempty buffer capacity was admitted exactly once.
pub struct Read<R: Return, F = fs::File, O = fs::Offset> {
    file: F,
    output: Lease<R, Open>,
    offset: O,
    length: transfer::NonZero,
}

type Watch<R> = Read<R, <Backend as file::raw::Directory>::Watch, ()>;
pub struct Batch<R: Return>(Watch<R>);

pub struct Metadata(fs::File);

impl Metadata {
    pub fn new(file: fs::File) -> Self {
        Self(file)
    }
}

/// The request type fixes its exact reply throughout the slot's lifetime.
pub trait Request<R: Return>: raw::Input<R> {
    type Output;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    System(dope_core::Errno),
    Submission(SubmitError),
    Allocation(alloc::Exhausted),
    Cancelled,
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MetadataError {
    Operation(Error),
    Value(metadata::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Full,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeError {
    Empty,
    Overflow(Overflow<{ bounded::MAX as u32 }>),
}

#[derive(Debug)]
pub enum CreateError {
    Capacity(table::Invalid),
    Allocation(alloc::Error),
    Route(lease::Error),
    Bound,
}

/// One route and its positive request capacity, shared by planning and storage.
pub struct Layout<ID: Identity> {
    capacity: table::Capacity,
    route: marker::PhantomData<fn() -> ID>,
}

impl<ID: Identity> Layout<ID> {
    pub fn try_new(count: NonZero<u32>) -> Result<Self, CreateError> {
        let capacity = table::Capacity::try_nonzero(count).map_err(CreateError::Capacity)?;
        Ok(Self {
            capacity: capacity.into(),
            route: marker::PhantomData,
        })
    }

    pub fn try_port<'d, R: Return<Item: buffer::raw::Target>>(
        &self,
    ) -> Result<Port<'d, R>, CreateError> {
        Port::try_new(self.capacity)
    }
}

impl<ID: Identity> settings::Resource for Layout<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(settings::Routes::singleton::<ID>()))
    }
}

type Slot<'a, 'd, R> = store::Entry<'a, (), Entry<'d, R>, 2, ()>;

/// A worker-local request/reply port. Construct once, then install one Reader.
///
/// Slots bound queued, native, and uncollected operations together. Buffer
/// residency remains charged by each supplied owner, including after completion.
pub struct Port<'d, R: Return = Release<Buffer<'d>>> {
    slots: store::Store<(), Entry<'d, R>, 2, ()>,
    capacity: table::Capacity,
    bound: cell::Cell<bool>,
    accepting: cell::Cell<bool>,
    pending: cell::Cell<usize>,
}

/// The installed owner retains the port and native flight group until Finish.
pub struct Reader<'p, 'd, ID: Identity, R: Return = Release<Buffer<'d>>> {
    port: &'p Port<'d, R>,
    _route: lease::Owner<'d, ID>,
    flights: flight::raw::Slots<'d, ID>,
    closing: Option<indices::SlotIndex>,
    free: Option<Box<Scratch>>,
}

impl<ID: Identity, R: Return> Unpin for Reader<'_, '_, ID, R> {}

enum Stage<'p, 'd, O: Request<R>, R: Return> {
    Request { port: &'p Port<'d, R>, request: O },
    Ticket(Ticket<'p, 'd, O, R>),
    Done,
}

#[must_use = "an operation does nothing unless it is driven"]
pub struct Operation<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    stage: Stage<'p, 'd, O, R>,
}

impl<'p, 'd, O: Request<R>, R: Return> Operation<'p, 'd, O, R> {
    pub fn new(port: &'p Port<'d, R>, request: O) -> Self {
        Self {
            stage: Stage::Request { port, request },
        }
    }
}

impl<O: Request<R>, R: Return> Unpin for Operation<'_, '_, O, R> {}

/// An affine reply registration; dropping it requests cancellation, not reclamation.
#[must_use = "poll the operation or drop its ticket to cancel it"]
pub struct Ticket<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    slot: Slot<'p, 'd, R>,
    operation: marker::PhantomData<fn() -> O>,
}

#[must_use = "a pending operation retains its reply registration"]
pub enum Poll<'p, 'd, O: Request<R>, R: Return = Release<Buffer<'d>>> {
    Pending(Ticket<'p, 'd, O, R>),
    Ready(O::Output),
}

enum Active<'d> {
    Open(flight::Flight<'d, kind::Open>),
    Read(flight::Flight<'d, kind::Read>),
    Watch(flight::Flight<'d, kind::Read>),
    Metadata(flight::Flight<'d, Sync>, Box<Scratch>),
}

enum Phase<'d> {
    Queued,
    Active { flight: Active<'d>, stopping: bool },
    Done,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Reply {
    Waiting,
    Cancelling,
    Detached,
}

impl<'d, R: Return<Item: buffer::raw::Target>> Port<'d, R> {
    fn try_new(capacity: table::Capacity) -> Result<Self, CreateError> {
        let slots = store::Store::<(), Entry<'d, R>, 2, ()>::try_new(capacity.count().get())
            .map_err(CreateError::Allocation)?;
        for (slot, index) in slots.iter().zip(capacity) {
            slot.state().initialize(index);
            slot.push::<FREE>(());
        }
        Ok(Self {
            slots,
            capacity,
            bound: cell::Cell::new(false),
            accepting: cell::Cell::new(false),
            pending: cell::Cell::new(0),
        })
    }

    /// Returns the unchanged request immediately on Full or Closed; no capacity
    /// waiter is registered. The caller retains its existing task admission policy.
    pub fn try_request<O: Request<R>>(
        &self,
        request: O,
    ) -> Result<Ticket<'_, 'd, O, R>, Rejected<O, Admission>> {
        if !self.accepting.get() {
            return Err(Rejected::new(request, Admission::Closed));
        }
        let Some((slot, ())) = self.slots.queue::<FREE>().next() else {
            return Err(Rejected::new(request, Admission::Full));
        };
        let entry = slot.state();
        entry.insert(request);
        entry.reply.set(Reply::Waiting);
        entry.phase.set(Phase::Queued);
        self.pending.set(self.pending.get() + 1);
        slot.push::<WORK>(());
        Ok(Ticket {
            slot,
            operation: marker::PhantomData,
        })
    }

    fn settle(&self, slot: &Slot<'_, 'd, R>) -> ops::ControlFlow<()> {
        slot.clear::<WORK>();
        self.pending.set(self.pending.get() - 1);
        let entry = slot.state();
        if entry.reply.get() == Reply::Detached {
            discard::<false, _>(slot, true);
            ops::ControlFlow::Continue(())
        } else {
            entry.phase.set(Phase::Done);
            if let Some(waiter) = entry.waiter.take() {
                waiter.wake();
                ops::ControlFlow::Continue(())
            } else {
                ops::ControlFlow::Break(())
            }
        }
    }
}

impl<R: Return> Drop for Port<'_, R> {
    fn drop(&mut self) {
        for slot in self.slots.iter() {
            if slot.get::<FREE>().is_none() {
                let phase = slot.state().phase.replace(Phase::Queued);
                let done = matches!(phase, Phase::Done);
                drop(phase);
                discard::<true, _>(&slot, done);
            }
        }
    }
}

impl<O: Request<R>, R: Return> Drop for Ticket<'_, '_, O, R> {
    fn drop(&mut self) {
        let slot = &self.slot;
        let entry = slot.state();
        entry.waiter.take();
        entry.reply.set(Reply::Detached);
        match entry.phase.replace(Phase::Queued) {
            Phase::Done => discard::<false, _>(slot, true),
            phase @ (Phase::Queued | Phase::Active { .. }) => {
                entry.phase.set(phase);
                slot.push::<WORK>(());
            }
        }
    }
}

impl<'p, 'd, ID: Identity, R: Return<Item: buffer::raw::Target>> Reader<'p, 'd, ID, R> {
    pub fn try_new(
        port: &'p Port<'d, R>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Self, CreateError> {
        if port.bound.get() {
            return Err(CreateError::Bound);
        }
        let mut route = lease::Owner::try_reserve(driver).map_err(CreateError::Route)?;
        let flights = route
            .driver()
            .storage()
            .try_flights(flight::Need::<ID>::new(flight::Capacity::table(
                port.capacity,
            )))
            .map_err(CreateError::Allocation)?
            .slots();
        port.bound.set(true);
        Ok(Self {
            port,
            _route: route.commit(),
            flights,
            closing: None,
            free: None,
        })
    }

    fn fail(&mut self, slot: &Slot<'_, 'd, R>, cause: Error) -> ops::ControlFlow<()> {
        slot.state().fail(cause);
        self.port.settle(slot)
    }

    fn close(&mut self) {
        if self.port.accepting.replace(false) {
            self.closing = Some(indices::SlotIndex::ZERO);
        }
    }

    fn advance(
        &mut self,
        turn: schedule::Turn<'_, 'd>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) {
        let port = self.port;
        loop {
            let Some(lease) = turn.app().lease() else {
                return;
            };
            let slot = if let Some((slot, ())) = port.slots.queue::<WORK>().next() {
                let _permit = lease.commit();
                slot
            } else {
                let Some(index) = self.closing else {
                    return;
                };
                self.closing = port.capacity.next(index);
                let Some(slot) = port.slots.get(index.index().into_usize()) else {
                    return;
                };
                let _permit = lease.commit();
                if slot.get::<FREE>().is_some() {
                    continue;
                }
                slot
            };
            let entry = slot.state();
            let canceled = entry.reply.get() != Reply::Waiting;
            let stop = canceled || !port.accepting.get();
            match entry.phase.replace(Phase::Queued) {
                Phase::Queued => {
                    let admitted = if canceled {
                        Err(Error::Cancelled)
                    } else if stop {
                        Err(Error::Shutdown)
                    } else {
                        entry.submit(&self.flights, &mut self.free, driver.context())
                    };
                    match admitted {
                        Ok(flight) => entry.phase.set(Phase::Active {
                            flight,
                            stopping: false,
                        }),
                        Err(Error::Submission(cause))
                            if matches!(cause.cause(), SubmitCause::Full) =>
                        {
                            slot.push::<WORK>(());
                            return;
                        }
                        Err(cause) => {
                            if self.fail(&slot, cause).is_break() {
                                turn.app().defer();
                            }
                        }
                    }
                }
                Phase::Active {
                    mut flight,
                    mut stopping,
                } => {
                    let mut retry = false;
                    let mut rejected = None;
                    if stop && !stopping {
                        let result = flight.stop(driver.context());
                        retry = matches!(result, Ok(cancel::Outcome::Deferred));
                        stopping = !retry;
                        rejected = result.err();
                    }
                    entry.phase.set(Phase::Active { flight, stopping });
                    if let Some(ref cause) = rejected {
                        driver.rejected(cause);
                    }
                    if retry {
                        slot.push::<WORK>(());
                        return;
                    }
                }
                Phase::Done => entry.phase.set(Phase::Done),
            }
        }
    }
}

impl<ID: Identity, R: Return> Drop for Reader<'_, '_, ID, R> {
    fn drop(&mut self) {
        self.port.accepting.set(false);
        while let Some(mut scratch) = self.free.take() {
            self.free = scratch.next.take();
        }
    }
}

impl<'d> Active<'d> {
    fn stop(&mut self, driver: &mut driver::Local<'d>) -> Result<cancel::Outcome, cancel::Failure> {
        match self {
            Self::Open(flight) => flight.try_stop(driver),
            Self::Read(flight) | Self::Watch(flight) => flight.try_stop(driver),
            Self::Metadata(flight, _) => flight.try_stop(driver),
        }
    }

    fn retire(self, free: &mut Option<Box<Scratch>>) {
        if let Self::Metadata(flight, scratch) = self {
            drop(flight);
            Scratch::release(free, scratch);
        }
    }
}

struct Scratch {
    output: metadata::Output,
    next: Option<Box<Self>>,
}

impl Scratch {
    fn acquire(free: &mut Option<Box<Self>>) -> Result<Box<Self>, Error> {
        match free.take() {
            Some(mut scratch) => {
                *free = scratch.next.take();
                Ok(scratch)
            }
            None => BoxExt::try_new(Self {
                output: metadata::Output::UNINIT,
                next: None,
            })
            .map_err(Error::Allocation),
        }
    }

    fn release(free: &mut Option<Box<Self>>, mut scratch: Box<Self>) {
        scratch.next = free.take();
        *free = Some(scratch);
    }
}

impl<R: Return<Item: buffer::raw::Target>> Read<R> {
    /// Reuses the admitted allocation without filling or copying it.
    pub fn at(mut self, offset: fs::Offset) -> Self {
        self.offset = offset;
        self
    }

    pub const fn offset(&self) -> fs::Offset {
        self.offset
    }

    /// Selects the left allocation without copying its initialized prefix.
    pub fn try_append(mut self, offset: fs::Offset) -> Result<Self, Rejected<Self, SizeError>> {
        use o3::base::num::bounded;

        let left =
            buffer::raw::Target::capacity(self.output.item()) - self.output.item().as_ref().len();
        // SAFETY: the private owner retains try_new's admitted capacity and prefix.
        let left = transfer::Len::from(unsafe { bounded::raw::U32::from_proven(left as u32) });
        let Some(length) = left.nonzero() else {
            return Err(Rejected::new(self, SizeError::Empty));
        };
        self.length = length;
        self.offset = offset;
        Ok(self)
    }
}

impl<'d> Read<Release<Buffer<'d>>> {
    pub fn try_allocate(
        file: fs::File,
        budget: &resident::Budget<'d>,
        length: transfer::NonZero,
        offset: fs::Offset,
    ) -> Result<Self, storage::AllocError<credit::Error>> {
        let output = storage::Owned::try_allocate(budget, length.widen().get())?;
        Ok(Self {
            file,
            output: Lease::open(Release::default(), output),
            offset,
            length,
        })
    }
}

impl<R: Return<Item: buffer::raw::Target>, F, O> Read<R, F, O> {
    pub fn try_new(
        file: F,
        output: Lease<R, Open>,
        offset: O,
    ) -> Result<Self, Rejected<(F, Lease<R, Open>, O), SizeError>> {
        let length = transfer::Len::try_new(buffer::raw::Target::capacity(output.item()))
            .map_err(SizeError::Overflow)
            .and_then(|length| length.nonzero().ok_or(SizeError::Empty));
        let length = match length {
            Ok(length) => length,
            Err(cause) => return Err(Rejected::new((file, output, offset), cause)),
        };
        Ok(Self {
            file,
            output,
            offset,
            length,
        })
    }

    pub fn into_parts(self) -> (F, Lease<R, Open>, O) {
        (self.file, self.output, self.offset)
    }

    fn prepare(&mut self) {
        let prefix = buffer::raw::Target::capacity(self.output.item()) - self.length.widen().get();
        buffer::raw::Target::truncate(self.output.item_mut(), prefix);
    }

    pub fn output(&self) -> bounded::Value<&[u8]> {
        // SAFETY: the private owner retains its admitted capacity, and initialized
        // length cannot exceed it. This borrow prevents resubmission or mutation.
        bounded::Value::from_raw(unsafe { bounded::raw::Input::new(self.output.item().as_ref()) })
    }

    fn borrow(&mut self) -> (&F, bounded::Value<&mut [mem::MaybeUninit<u8>]>, &O) {
        let output = self.output.item_mut();
        // SAFETY: admission retains this positive suffix through native access;
        // the read operation only initializes bytes and cannot change the backing.
        let output = bounded::Value::from_raw(unsafe {
            bounded::raw::Input::new(buffer::raw::Target::spare(output))
        });
        (&self.file, output, &self.offset)
    }

    fn complete(&mut self, amount: transfer::NonZero) {
        let output = self.output.item_mut();
        // SAFETY: the matching terminal CQ ended native access and initialized
        // this suffix within the exact admitted window.
        unsafe { buffer::raw::Target::complete(output, amount.widen().get()) };
    }
}

impl<R: Return<Item: buffer::raw::Target>> Batch<R> {
    pub fn events(&self) -> <Backend as file::raw::Directory>::Events<'_> {
        // SAFETY: private successful watch completion follows the matching terminal
        // CQ. Watch preparation discards any prior prefix; errors never yield Batch.
        unsafe {
            <Backend as file::raw::Directory>::watch_events(
                &self.0.file,
                self.0.output().into_inner(),
            )
        }
    }

    pub fn into_read(self) -> Watch<R> {
        self.0
    }
}

union Inputs<R: Return> {
    open: mem::ManuallyDrop<fs::OpenRequest>,
    directory: mem::ManuallyDrop<fs::OpenRequest<fs::Dir>>,
    read: mem::ManuallyDrop<Read<R>>,
    watch: mem::ManuallyDrop<Watch<R>>,
    metadata: mem::ManuallyDrop<Metadata>,
}

union Results {
    open: mem::ManuallyDrop<Result<fs::File, Error>>,
    read: mem::ManuallyDrop<Result<transfer::Len, Error>>,
    metadata: mem::ManuallyDrop<Result<metadata::Value, MetadataError>>,
}

struct Entry<'d, R: Return> {
    index: cell::UnsafeCell<mem::MaybeUninit<indices::SlotIndex>>,
    phase: cell::Cell<Phase<'d>>,
    waiter: cell::Cell<Option<wake::Waker<'d>>>,
    reply: cell::Cell<Reply>,
    kind: cell::Cell<raw::Kind>,
    input: cell::UnsafeCell<mem::MaybeUninit<Inputs<R>>>,
    result: cell::UnsafeCell<mem::MaybeUninit<Results>>,
}

impl<'d, R: Return> Default for Entry<'d, R> {
    fn default() -> Self {
        Self {
            index: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
            phase: cell::Cell::new(Phase::Queued),
            waiter: cell::Cell::new(None),
            reply: cell::Cell::new(Reply::Detached),
            kind: cell::Cell::new(raw::Kind::Open),
            input: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
            result: cell::UnsafeCell::new(mem::MaybeUninit::uninit()),
        }
    }
}

impl<'d, R: Return> Entry<'d, R> {
    fn initialize(&self, index: indices::SlotIndex) {
        // SAFETY: Port builds these same counted slots before exposing any ticket.
        unsafe { (*self.index.get()).write(index) };
    }

    fn insert<O: Request<R>>(&self, mut request: O)
    where
        R::Item: buffer::raw::Target,
    {
        // SAFETY: sealed Input fixes O to the exact union member named by KIND.
        unsafe {
            let input = &raw mut request;
            match O::KIND {
                raw::Kind::Read => (*input.cast::<Read<R>>()).prepare(),
                raw::Kind::Watch => (*input.cast::<Watch<R>>()).prepare(),
                raw::Kind::Open | raw::Kind::Directory | raw::Kind::Metadata => {}
            }
        }
        // SAFETY: the sealed request is one of Inputs' exact members. All union
        // members start at offset zero; FREE owns this vacant, aligned storage.
        unsafe { (*self.input.get()).as_mut_ptr().cast::<O>().write(request) };
        self.kind.set(O::KIND);
    }

    fn fail(&self, cause: Error) {
        let result = match self.kind.get() {
            raw::Kind::Open | raw::Kind::Directory => Results {
                open: mem::ManuallyDrop::new(Err(cause)),
            },
            raw::Kind::Read | raw::Kind::Watch => Results {
                read: mem::ManuallyDrop::new(Err(cause)),
            },
            raw::Kind::Metadata => Results {
                metadata: mem::ManuallyDrop::new(Err(MetadataError::Operation(cause))),
            },
        };
        // SAFETY: this unsubmitted or native-quiescent operation has no prior result.
        unsafe { (*self.result.get()).write(result) };
    }
}

impl<R: Return> Request<R> for fs::OpenRequest {
    type Output = (Self, Result<fs::File, Error>);
}

impl<R: Return> Request<R> for fs::OpenRequest<fs::Dir> {
    type Output = (path::Confined, Result<fs::Dir, Error>);
}

impl<R: Return> Request<R> for Read<R> {
    type Output = (Self, Result<transfer::Len, Error>);
}

impl<R: Return> Request<R> for Watch<R> {
    type Output = Result<Batch<R>, Rejected<Self, Error>>;
}

impl<R: Return> Request<R> for Metadata {
    type Output = (fs::File, Result<metadata::Value, MetadataError>);
}

impl<'p, 'd, O: Request<R>, R: Return> Ticket<'p, 'd, O, R> {
    pub fn poll<const CANCEL: bool>(self, waiter: Option<wake::Waker<'d>>) -> Poll<'p, 'd, O, R> {
        if self.is_pending::<CANCEL>(waiter) {
            Poll::Pending(self)
        } else {
            // SAFETY: this same ticket observed terminal completion; no driver call intervenes.
            Poll::Ready(unsafe { self.complete() })
        }
    }

    fn is_pending<const CANCEL: bool>(&self, waiter: Option<wake::Waker<'d>>) -> bool {
        let entry = self.slot.state();
        // SAFETY: this thread-bound slot cannot mutate during this discriminant-only borrow.
        if matches!(unsafe { &*entry.phase.as_ptr() }, Phase::Done) {
            return false;
        }
        if CANCEL && entry.reply.replace(Reply::Cancelling) == Reply::Waiting {
            self.slot.push::<{ WORK }>(());
        }
        entry.waiter.set(waiter);
        true
    }

    /// # Safety
    /// This exact ticket just observed Done without an intervening driver call.
    unsafe fn complete(self) -> O::Output {
        let entry = self.slot.state();
        // SAFETY: the original terminal completion initialized this O's result
        // and ended native access; this ticket is its sole consuming owner.
        let (request, result) = unsafe {
            (
                (*entry.input.get()).as_ptr().cast::<O>().read(),
                (*entry.result.get()).as_ptr().cast::<O::Result>().read(),
            )
        };
        self.slot.push::<FREE>(());
        mem::forget(self);
        unsafe { request.complete(result) }
    }
}

impl<'d, O: Request<R>, R: Return<Item: buffer::raw::Target>> Fiber<'d>
    for Operation<'_, 'd, O, R>
{
    type Output = Result<O::Output, Rejected<O, Admission>>;

    fn poll(call: context::PollCall<'_, '_, 'd, Self>) -> task::Poll<Self::Output> {
        let (this, context) = call.into_parts();
        let this = this.get_mut();
        if let Stage::Ticket(ticket) = &this.stage {
            if ticket.is_pending::<false>(Some(context.completion())) {
                return task::Poll::Pending;
            }
        }
        match mem::replace(&mut this.stage, Stage::Done) {
            Stage::Request { port, request } => match port.try_request(request) {
                Ok(ticket) => {
                    ticket.slot.state().waiter.set(Some(context.completion()));
                    this.stage = Stage::Ticket(ticket);
                    task::Poll::Pending
                }
                Err(cause) => task::Poll::Ready(Err(cause)),
            },
            Stage::Ticket(ticket) => {
                // SAFETY: this same ticket observed Done above; consuming its
                // containing stage neither reenters the driver nor exposes it.
                task::Poll::Ready(Ok(unsafe { ticket.complete() }))
            }
            Stage::Done => task::Poll::Pending,
        }
    }
}

unsafe fn release<const NATURAL: bool, O: Request<R>, R: Return>(
    slot: &Slot<'_, '_, R>,
    done: bool,
) {
    let entry = slot.state();
    // SAFETY: the caller selected the exact sealed member under terminal or
    // unsubmitted authority. Done alone permits reading the native result.
    let input = unsafe { (*entry.input.get()).as_ptr().cast::<O>().read() };
    let result = if done {
        Some(unsafe { (*entry.result.get()).as_ptr().cast::<O::Result>().read() })
    } else {
        None
    };
    slot.push::<FREE>(());
    if NATURAL {
        drop(result);
        drop(input);
    } else {
        drop((input, result));
    }
}

fn discard<const NATURAL: bool, R: Return>(slot: &Slot<'_, '_, R>, done: bool) {
    // SAFETY: the private owning caller removed this operation's phase; Kind
    // and its typed payload were published together in the same fixed slot.
    unsafe {
        match slot.state().kind.get() {
            raw::Kind::Open => release::<NATURAL, fs::OpenRequest, R>(slot, done),
            raw::Kind::Directory => release::<NATURAL, fs::OpenRequest<fs::Dir>, R>(slot, done),
            raw::Kind::Read => release::<NATURAL, Read<R>, R>(slot, done),
            raw::Kind::Watch => release::<NATURAL, Watch<R>, R>(slot, done),
            raw::Kind::Metadata => release::<NATURAL, Metadata, R>(slot, done),
        }
    }
}

impl<'d, R: Return<Item: buffer::raw::Target>> Entry<'d, R> {
    fn submit<ID: Identity>(
        &self,
        slots: &flight::raw::Slots<'d, ID>,
        free: &mut Option<Box<Scratch>>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Active<'d>, Error> {
        // SAFETY: Port initialized every index before exposing this fixed storage.
        let index = unsafe { (*self.index.get()).assume_init_read() };
        let target = driver
            .driver_ref()
            .targets::<ID>()
            .bind(index, Epoch::INITIAL);
        // SAFETY: the caller owns the unsubmitted phase of this exact input.
        // Request and native options stay in this fixed slot until terminal completion.
        unsafe {
            let input = (*self.input.get()).as_mut_ptr();
            match self.kind.get() {
                raw::Kind::Open => slots
                    .try_file(&mut *driver, (*input).open.submission(target))
                    .map(Active::Open)
                    .map_err(Error::Submission),
                raw::Kind::Directory => slots
                    .try_file(&mut *driver, (*input).directory.submission(target))
                    .map(Active::Open)
                    .map_err(Error::Submission),
                raw::Kind::Read => {
                    let (file, output, offset) = (*(*input).read).borrow();
                    let request = fs::Submission::read_at(file.as_fd(), output, *offset, target);
                    slots
                        .try_file(&mut *driver, request)
                        .map(Active::Read)
                        .map_err(Error::Submission)
                }
                raw::Kind::Watch => {
                    let (watch, output, ()) = (*(*input).watch).borrow();
                    let request = fs::Submission::watch(watch, output, target);
                    slots
                        .try_file(&mut *driver, request)
                        .map(Active::Watch)
                        .map_err(Error::Submission)
                }
                raw::Kind::Metadata => {
                    let mut scratch = Scratch::acquire(free)?;
                    let request = fs::Submission::metadata(
                        (&(*input).metadata).0.as_fd(),
                        &mut scratch.output,
                        target,
                    );
                    match slots.try_file(&mut *driver, request) {
                        Ok(flight) => Ok(Active::Metadata(flight, scratch)),
                        Err(cause) => {
                            Scratch::release(free, scratch);
                            Err(Error::Submission(cause))
                        }
                    }
                }
            }
        }
    }
}

impl<'d, ID: Identity, R: Return<Item: buffer::raw::Target>> executor::raw::Layout<'d>
    for Reader<'_, 'd, ID, R>
{
    type Scope = marker::PhantomData<ID>;
    type ParkPlan = ();
}
