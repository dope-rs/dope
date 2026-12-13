//! Bounded, owned file operations retained through native completion.

use std::{marker, num::NonZero};

use dope_core::{
    Backend,
    dope_sys::io::file::{self, metadata, native},
    driver::{
        result::SubmitError,
        route::{self, Identity, table},
        schedule::ready::wake,
        settings::{self, claim, errors},
    },
    io::{fs, transfer},
};
use o3::{
    alloc,
    base::num::bounded,
    buffer::{self, bytes::bounded::Value, resident::Budget, storage},
    depot::queue::indexed::fifo::resident::{self, Admission, Installed, Pair, Store},
    mem::{
        Lease, Rejected, Return, credit,
        lease::Open,
        slot::{Fork, Leaf},
    },
};

mod reader;
mod sealed;

pub use reader::Reader;
use sealed::{
    replies::Inspect,
    requests::{Domain, Input},
};
pub use sealed::{
    replies::{Opened, Opening, Operation, Poll, Ticket},
    requests::Batch,
};

const LAST: u32 = route::SLOT_MASK as u32;
type Capacity = bounded::raw::NonZeroU32<1, { LAST + 1 }>;

/// Exclusive storage carrying its original resident-byte charge.
type Buffer<'d> = storage::Owned<Budget<'d>>;
type Output<R> = buffer::raw::Output<(Lease<R, Open>, u32)>;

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
    output: Output<R>,
    offset: O,
}

impl<R: Return, F, O> Read<R, F, O> {
    fn from_payload((file, output, offset): Payload<R, F, O>) -> Self {
        Self {
            file,
            output,
            offset,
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
    pub fn try_append(
        mut self,
        offset: fs::Offset,
    ) -> Result<Self, Rejected<Self, buffer::raw::SizeError>> {
        if self.output.try_append().is_err() {
            return Err(Rejected::new(self, buffer::raw::SizeError::Empty));
        }
        Ok(self.at(offset))
    }
}

impl<'d> Read<Release<Buffer<'d>>> {
    pub fn try_allocate(
        file: fs::File,
        budget: &Budget<'d>,
        length: transfer::NonZero,
        offset: fs::Offset,
    ) -> Result<Self, storage::AllocError<credit::Error>> {
        Ok(Self {
            file,
            output: Output::try_allocate(Release::default(), *budget, length.bound())?,
            offset,
        })
    }
}

impl<R: Return<Item: buffer::raw::Target>, F, O> Read<R, F, O> {
    pub fn try_new(
        file: F,
        output: Lease<R, Open>,
        offset: O,
    ) -> Result<Self, Rejected<Parts<F, R, O>, buffer::raw::SizeError>> {
        match Output::try_new(output) {
            Ok(output) => Ok(Self {
                file,
                output,
                offset,
            }),
            Err(rejected) => {
                let (output, cause) = rejected.into_parts();
                Err(Rejected::new((file, output, offset), cause))
            }
        }
    }

    pub fn into_parts(self) -> Parts<F, R, O> {
        (self.file, self.output.into_lease(), self.offset)
    }

    pub fn output(&self) -> Value<&[u8]> {
        self.output.initialized()
    }
}

type Watch<R> = Read<R, <Backend as native::Dir>::Watch, ()>;
type Parts<F, R, O> = (F, Lease<R, Open>, O);

type Meta = (file::Kind, fs::Len, Option<metadata::Identity>);
type Payload<R, F = fs::File, O = fs::Offset> = (F, Output<R>, O);
type Observe<R> = fs::Read<R, <Backend as native::Dir>::Watch, ()>;
type Notice<'d> = Option<Option<wake::Address<'d>>>;
type Size = Result<(file::Kind, fs::Len), MetadataError>;
type Stat = Pair<fs::File, Size>;
type OpenResult = Result<fs::File, Error>;
type Directory = Result<fs::Directory, Error>;
type Amount = Result<transfer::Len, Error>;
type Details = Result<Meta, MetadataError>;
type Events<R> = resident::Return<fs::Batch<R>>;

type Reads<R> = Fork<Leaf<Pair<fs::Read<R>, Amount>>, Leaf<Pair<Observe<R>, Error, Events<R>>>>;
type Opens =
    Fork<Leaf<Pair<fs::OpenRequest, OpenResult>>, Leaf<Pair<fs::OpenRequest<fs::Dir>, Directory>>>;
type Info = Fork<Leaf<Pair<fs::OpenRequest, OpenResult, Stat>>, Leaf<Pair<fs::File, Details>>>;
type Shape<R> = Fork<Reads<R>, Fork<Opens, Info>>;

#[repr(transparent)]
pub struct Metadata(fs::File);

impl Metadata {
    pub fn new(file: fs::File) -> Self {
        Self(file)
    }
}

/// The request type fixes its exact reply throughout the slot's lifetime.
pub trait Request<R: Return>: Input<R> {}

impl<R: Return, O: Input<R>> Request<R> for O {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Error {
    System(dope_core::Errno),
    Submission(SubmitError),
    Allocation(alloc::Exhausted),
    Cancelled,
    Shutdown,
}

impl From<SubmitError> for Error {
    fn from(error: SubmitError) -> Self {
        Self::Submission(error)
    }
}

impl From<fs::InspectError> for Error {
    fn from(error: fs::InspectError) -> Self {
        match error {
            fs::InspectError::Allocate(cause) => Self::Allocation(cause),
            fs::InspectError::Submit(cause) => Self::Submission(cause),
        }
    }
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

#[derive(Debug)]
pub enum CreateError {
    Capacity(table::Invalid),
    Installed(Installed),
    Allocation(alloc::Error),
}

pub struct Storage<'d, ID: Identity, R: Return = Release<Buffer<'d>>> {
    port: Port<'d, R>,
    capacity: table::Capacity,
    route: crate::Family<ID>,
}

impl<'d, ID: Identity, R: Return> Storage<'d, ID, R> {
    pub fn port(&self) -> &Port<'d, R> {
        &self.port
    }
}

/// One route and its positive request capacity, shared by planning and storage.
pub struct Layout<ID: Identity> {
    capacity: Capacity,
    route: marker::PhantomData<fn() -> ID>,
}

impl<ID: Identity> Layout<ID> {
    pub fn try_new(count: NonZero<u32>) -> Result<Self, CreateError> {
        let capacity = table::Capacity::try_nonzero(count).map_err(CreateError::Capacity)?;
        Ok(Self {
            capacity,
            route: marker::PhantomData,
        })
    }

    pub fn try_storage<'d, R: Return<Item: buffer::raw::Target>>(
        &self,
    ) -> Result<Storage<'d, ID, R>, CreateError> {
        Ok(Storage {
            port: Port {
                slots: Store::try_new(self.capacity).map_err(CreateError::Allocation)?,
            },
            capacity: self.capacity.into(),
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

/// A worker-local request/reply port. Construct once, then install one Reader.
///
/// Slots bound queued, native, and uncollected operations together. Buffer
/// residency remains charged by each supplied owner, including after completion.
pub struct Port<'d, R: Return = Release<Buffer<'d>>> {
    slots: Store<Domain<'d, R>>,
}

impl<'d, R: Return<Item: buffer::raw::Target>> Port<'d, R> {
    /// Returns the unchanged request immediately on Full or Closed; no capacity
    /// waiter is registered. The caller retains its admission policy.
    pub fn try_request<O: Request<R>>(
        &self,
        request: O,
        waiter: Option<wake::Address<'d>>,
    ) -> Result<Ticket<'_, 'd, O, R>, Rejected<O, Admission>> {
        let vacant = match self.slots.try_reserve() {
            Ok(vacant) => vacant,
            Err(cause) => return Err(Rejected::new(request, cause)),
        };
        Ok(Ticket(vacant.insert::<O::Path>(request.prepare(), waiter)))
    }
}
