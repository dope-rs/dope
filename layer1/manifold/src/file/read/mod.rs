//! Bounded, owned file operations retained through native completion.

use std::{cell, marker, num::NonZero, ops};

use dope_core::{
    Backend,
    dope_sys::io::file::{self, metadata},
    driver::{
        result::SubmitError,
        route::{Identity, table},
        schedule::ready::wake,
        settings::{self, claim, errors},
    },
    io::{fs, transfer},
};
use o3::{
    alloc,
    base::num::bounded::Overflow,
    buffer::{self, bytes::bounded, resident, storage},
    depot::queue::indexed::fifo::store,
    mem::{Lease, Rejected, Return, credit, lease::Open},
};

pub mod raw;
mod reader;
mod sealed;

pub use reader::Reader;
use sealed::replies::Inspect;
use sealed::requests;
pub use sealed::{
    replies::{Opened, Opening, Operation, Poll, Ticket},
    requests::Batch,
};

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
        let left = requests::remaining(&self);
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
        let output = storage::Owned::try_allocate(*budget, length.widen().get())?;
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
    ) -> Result<Self, Rejected<Parts<F, R, O>, SizeError>> {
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

    pub fn into_parts(self) -> Parts<F, R, O> {
        (self.file, self.output, self.offset)
    }

    fn prepare(&mut self) {
        let prefix = buffer::raw::Target::capacity(self.output.item()) - self.length.widen().get();
        buffer::raw::Target::truncate(self.output.item_mut(), prefix);
    }

    pub fn output(&self) -> bounded::Value<&[u8]> {
        bounded::Value::from_raw(requests::initialized(self))
    }
}

type Watch<R> = Read<R, <Backend as file::raw::Directory>::Watch, ()>;
type Parts<F, R, O> = (F, Lease<R, Open>, O);

type Meta = (file::Kind, fs::Len, Option<metadata::Identity>);

#[repr(transparent)]
pub struct Metadata(fs::File);

impl Metadata {
    pub fn new(file: fs::File) -> Self {
        Self(file)
    }
}

/// The request type fixes its exact reply throughout the slot's lifetime.
pub trait Request<R: Return>: raw::Input<R> {}

impl<R: Return, O: raw::Input<R>> Request<R> for O {}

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
pub enum OpenError {
    Open(Error),
    Metadata(MetadataError),
    Closed,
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
}

pub struct Storage<'d, ID: Identity, R: Return = Release<Buffer<'d>>> {
    port: Port<'d, R>,
    route: crate::Family<ID>,
}

impl<'d, ID: Identity, R: Return> Storage<'d, ID, R> {
    pub fn port(&self) -> &Port<'d, R> {
        &self.port
    }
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

    pub fn try_storage<'d, R: Return<Item: buffer::raw::Target>>(
        &self,
    ) -> Result<Storage<'d, ID, R>, CreateError> {
        Ok(Storage {
            port: Port::try_new(self.capacity)?,
            route: self.route,
        })
    }
}

impl<ID: Identity> settings::Resource for Layout<ID> {
    type Domains = ();

    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(settings::Routes::singleton::<ID>()))
    }
}

type Slot<'a, 'd, R> = store::Entry<'a, (), raw::Entry<'d, R>, 2, ()>;

/// A worker-local request/reply port. Construct once, then install one Reader.
///
/// Slots bound queued, native, and uncollected operations together. Buffer
/// residency remains charged by each supplied owner, including after completion.
pub struct Port<'d, R: Return = Release<Buffer<'d>>> {
    slots: store::Store<(), raw::Entry<'d, R>, 2, ()>,
    capacity: table::Capacity,
    accepting: cell::Cell<bool>,
    pending: cell::Cell<usize>,
}

impl<'d, R: Return<Item: buffer::raw::Target>> Port<'d, R> {
    fn try_new(capacity: table::Capacity) -> Result<Self, CreateError> {
        let slots = store::Store::<(), raw::Entry<'d, R>, 2, ()>::try_new(capacity.count().get())
            .map_err(CreateError::Allocation)?;
        for slot in slots.iter() {
            slot.push::<FREE>(());
        }
        Ok(Self {
            slots,
            capacity,
            accepting: cell::Cell::new(false),
            pending: cell::Cell::new(0),
        })
    }

    /// Returns the unchanged request immediately on Full or Closed; no capacity
    /// waiter is registered. The caller retains its existing task admission policy.
    pub fn try_request<O: Request<R>>(
        &self,
        request: O,
        waiter: Option<wake::Waker<'d>>,
    ) -> Result<Ticket<'_, 'd, O, R>, Rejected<O, Admission>> {
        match self.try_slot() {
            Ok(slot) => Ok(self.start(slot, request, waiter)),
            Err(error) => Err(Rejected::new(request, error)),
        }
    }

    fn try_slot(&self) -> Result<Slot<'_, 'd, R>, Admission> {
        if !self.accepting.get() {
            return Err(Admission::Closed);
        }
        self.slots
            .queue::<FREE>()
            .next()
            .map(|(slot, ())| slot)
            .ok_or(Admission::Full)
    }

    fn start<'a, O: Request<R>>(
        &self,
        slot: Slot<'a, 'd, R>,
        request: O,
        waiter: Option<wake::Waker<'d>>,
    ) -> Ticket<'a, 'd, O, R> {
        slot.state().insert(request, waiter);
        self.pending.set(self.pending.get() + 1);
        slot.push::<WORK>(());
        Ticket {
            slot,
            operation: marker::PhantomData,
        }
    }

    fn settle(&self, slot: &Slot<'_, 'd, R>) -> ops::ControlFlow<()> {
        slot.clear::<WORK>();
        self.pending.set(self.pending.get() - 1);
        let entry = slot.state();
        if entry.reply.get() == raw::Reply::Detached {
            raw::Entry::discard::<false>(slot, true);
            ops::ControlFlow::Continue(())
        } else {
            entry.phase.set(raw::Phase::Done);
            if let Some(waiter) = entry.waiter.get() {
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
                let phase = slot.state().phase.replace(raw::Phase::Queued);
                let done = matches!(phase, raw::Phase::Done);
                drop(phase);
                raw::Entry::discard::<true>(&slot, done);
            }
        }
    }
}
