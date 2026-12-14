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
    buffer::{self, resident::Budget, storage},
    depot::queue::indexed::fifo::resident::{self, Admission, Installed, Pair, Store},
    mem::{
        Rejected, Return,
        slot::{Fork, Leaf},
    },
};

mod reader;
mod sealed;

pub use reader::Reader;
pub use sealed::replies::{Completion, Inspect, Poll, Slot, Ticket};
use sealed::requests::{Domain, Input};

const LAST: u32 = route::SLOT_MASK as u32;
type Capacity = bounded::raw::NonZeroU32<1, { LAST + 1 }>;

/// Exclusive storage carrying its original resident-byte charge.
type Buffer<'d> = storage::Owned<Budget<'d>>;

type Watch<R> = fs::ReadRequest<R, <Backend as native::Dir>::Watch, ()>;
type Observe<R> = fs::Read<R, <Backend as native::Dir>::Watch, ()>;
type Notice<'d> = Option<Option<wake::Address<'d>>>;
type Size = Result<(file::Kind, fs::Len), MetadataError>;
type Stat = Pair<fs::File, Size>;
type OpenResult = Result<fs::File, Error>;
type Directory = Result<fs::Directory, Error>;
type Amount = Result<transfer::Len, Error>;
type Events<R> = resident::Return<fs::Batch<R>>;

type Reads<R> = Fork<Leaf<Pair<fs::Read<R>, Amount>>, Leaf<Pair<Observe<R>, Error, Events<R>>>>;
type Opens =
    Fork<Leaf<Pair<fs::OpenRequest, OpenResult>>, Leaf<Pair<fs::OpenRequest<fs::Dir>, Directory>>>;
type Shape<R> = Fork<Reads<R>, Fork<Opens, Leaf<Pair<fs::OpenRequest, OpenResult, Stat>>>>;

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

pub struct Storage<'d, ID: Identity, R: Return = fs::Release<Buffer<'d>>> {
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
pub struct Port<'d, R: Return = fs::Release<Buffer<'d>>> {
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
        Ok(Ticket(vacant.insert::<O::Path>(request.into(), waiter)))
    }
}
