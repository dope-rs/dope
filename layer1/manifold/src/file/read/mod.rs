//! Bounded, owned file operations retained through native completion.

use std::{cell, marker, mem, num::NonZero, ops, task};

use dope_core::{
    Backend,
    dope_sys::io::file::{self, metadata},
    driver::{
        result::SubmitError,
        route::{Identity, lease, table},
        schedule::ready::wake,
        settings::{self, claim, errors},
    },
    executor::task::{Fiber, context},
    io::{fs, fs::path, transfer},
};
use o3::{
    alloc,
    base::num::bounded::Overflow,
    buffer::{self, bytes::bounded, resident, storage},
    depot::queue::indexed::fifo::store,
    mem::{Lease, Rejected, Return, credit, lease::Open},
};

mod entry;
pub mod raw;
mod reader;

use entry::{Entry, Phase, Reply};
pub use reader::Reader;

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

type Meta = (file::Kind, fs::Len, Option<metadata::Identity>);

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
        slot.state().insert(request);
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
            entry::discard::<false, _>(slot, true);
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
                entry::discard::<true, _>(&slot, done);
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
        if entry.is_done() {
            entry::discard::<false, _>(slot, true);
        } else {
            slot.push::<WORK>(());
        }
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

impl<R: Return> Request<R> for fs::raw::OpenRequest {
    type Output = (Self, Result<fs::File, Error>);
}

impl<R: Return> Request<R> for fs::raw::OpenRequest<()> {
    type Output = Result<fs::File, Error>;
}

impl<R: Return> Request<R> for fs::raw::OpenRequest<fs::Dir> {
    type Output = (path::Confined, Result<fs::Dir, Error>);
}

impl<R: Return> Request<R> for Read<R> {
    type Output = (Self, Result<transfer::Len, Error>);
}

impl<R: Return> Request<R> for Watch<R> {
    type Output = Result<Batch<R>, Rejected<Self, Error>>;
}

impl<R: Return> Request<R> for Metadata {
    type Output = (fs::File, Result<Meta, MetadataError>);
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
        if entry.is_done() {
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
