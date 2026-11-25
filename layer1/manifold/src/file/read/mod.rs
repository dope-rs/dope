//! Bounded, owned file operations retained through native completion.

use std::{cell, marker, num::NonZero, pin};

use dope_core::{
    driver::{
        self,
        result::{SubmitCause, SubmitError},
        retained::flight,
        route::{self, Identity, indices, lease, table},
        schedule,
        settings::{self, claim, errors},
    },
    io::fs,
};
use dope_runtime::executor;
use o3::{
    alloc,
    buffer::{bytes::bounded, raw::Target, resident, storage},
    depot::queue::indexed::shared,
    mem::{self, Rejected, Return, lease::Open},
};

use crate::app::dispatch;

pub mod raw;

const FREE: usize = 0;
const WORK: usize = 1;

/// Exclusive storage carrying its original resident-byte charge.
pub type Buffer<'d> = storage::Owned<resident::Budget<'d>>;

#[derive(Debug)]
pub struct Release<T>(marker::PhantomData<T>);

impl<T> Default for Release<T> {
    fn default() -> Self {
        Self(marker::PhantomData)
    }
}

impl<T> Return for Release<T> {
    type Item = T;

    #[inline]
    fn return_item(self, item: Self::Item) {
        drop(item);
    }
}

/// A read whose nonempty buffer capacity was admitted exactly once.
pub type Read<R> = raw::Read<R, fs::File, fs::Offset>;
pub type Parts<R> = (fs::File, mem::Lease<R, Open>, fs::Offset);
pub type Watch<R> = raw::Read<R, fs::watch::Watch, ()>;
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
    Value(fs::metadata::Error),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Admission {
    Full,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SizeError {
    Empty,
    Overflow(bounded::Overflow),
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

    pub fn try_port<'d, R: Return<Item: Target>>(&self) -> Result<Port<'d, R>, CreateError> {
        Port::try_new(self.capacity)
    }
}

impl<ID: Identity> settings::Resource for Layout<ID> {
    fn include_in(&self, needs: claim::Needs) -> Result<claim::Needs, errors::Claim> {
        needs.include(claim::Claim::new(settings::Routes::singleton::<ID>()))
    }
}

type Slot<'a, 'd, R> = shared::Slot<'a, (), raw::Entry<'d, R>, 2>;

/// A worker-local request/reply port. Construct once, then install one Reader.
///
/// Slots bound queued, native, and uncollected operations together. Buffer
/// residency remains charged by each supplied owner, including after completion.
pub struct Port<'d, R: Return = Release<Buffer<'d>>> {
    slots: shared::Fifo<(), raw::Entry<'d, R>, 2>,
    capacity: table::Capacity,
    bound: cell::Cell<bool>,
    accepting: cell::Cell<bool>,
    pending: cell::Cell<usize>,
}

/// The installed owner retains the port and native flight group until Finish.
pub struct Reader<'p, 'd, ID: Identity, R: Return = Release<Buffer<'d>>> {
    port: &'p Port<'d, R>,
    _route: lease::Owner<'d, ID>,
    flights: flight::Slots<'d, ID>,
    closing: Option<indices::SlotIndex>,
    free: Option<Box<raw::Scratch>>,
}

// No field is structurally pinned: the borrowed port retains its fixed heap
// slots, and the route and flight handles do not retain their own addresses.
impl<ID: Identity, R: Return> Unpin for Reader<'_, '_, ID, R> {}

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
    Open(flight::Flight<'d, route::kind::Open>),
    Read(flight::Flight<'d, route::kind::Read>),
    Watch(flight::Flight<'d, route::kind::Read>),
    Metadata(flight::Flight<'d, route::kind::Sync>, Box<raw::Scratch>),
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

impl<'d, R: Return<Item: Target>> Port<'d, R> {
    fn try_new(capacity: table::Capacity) -> Result<Self, CreateError> {
        let slots = shared::Fifo::try_with(capacity.count().get(), raw::Entry::new)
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
        mut request: O,
    ) -> Result<Ticket<'_, 'd, O, R>, Rejected<O, Admission>> {
        if !self.accepting.get() {
            return Err(Rejected::new(request, Admission::Closed));
        }
        let Some((slot, ())) = self.slots.next::<FREE>() else {
            return Err(Rejected::new(request, Admission::Full));
        };
        request.prepare();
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

    fn settle(&self, slot: &Slot<'_, 'd, R>) -> bool {
        slot.clear::<WORK>();
        self.pending.set(self.pending.get() - 1);
        let entry = slot.state();
        if entry.reply.get() == Reply::Detached {
            raw::discard::<false, _>(slot, true);
            false
        } else {
            entry.phase.set(Phase::Done);
            if let Some(waiter) = entry.waiter.take() {
                waiter.wake();
                false
            } else {
                true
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
                raw::discard::<true, _>(&slot, done);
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
            Phase::Done => raw::discard::<false, _>(slot, true),
            phase @ (Phase::Queued | Phase::Active { .. }) => {
                entry.phase.set(phase);
                slot.push::<WORK>(());
            }
        }
    }
}

impl<'p, 'd, ID: Identity, R: Return<Item: Target>> Reader<'p, 'd, ID, R> {
    pub fn try_new(
        port: &'p Port<'d, R>,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<Self, CreateError> {
        if port.bound.get() {
            return Err(CreateError::Bound);
        }
        let mut route = lease::Owner::try_reserve(driver).map_err(CreateError::Route)?;
        let flights = route
            .driver()
            .storage
            .reborrow()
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

    fn fail(&mut self, slot: &Slot<'_, 'd, R>, cause: Error) -> bool {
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
        driver: &mut dispatch::raw::Context<'_, 'd, dispatch::raw::Retained>,
    ) {
        let port = self.port;
        loop {
            let Some(lease) = turn.app().lease() else {
                return;
            };
            let slot = if let Some((slot, ())) = port.slots.next::<WORK>() {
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
            let cancelled = entry.reply.get() != Reply::Waiting;
            let stop = cancelled || !port.accepting.get();
            match entry.phase.replace(Phase::Queued) {
                Phase::Queued => {
                    let submitted = if cancelled {
                        Err(Error::Cancelled)
                    } else if stop {
                        Err(Error::Shutdown)
                    } else {
                        raw::submit(entry, &self.flights, &mut self.free, driver)
                    };
                    match submitted {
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
                            if self.fail(&slot, cause) {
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
                        match flight.stop(driver) {
                            Ok(flight::cancel::Outcome::Deferred) => retry = true,
                            Ok(
                                flight::cancel::Outcome::Submitted
                                | flight::cancel::Outcome::Queued
                                | flight::cancel::Outcome::Completed,
                            ) => stopping = true,
                            Err(cause) => {
                                stopping = true;
                                rejected = Some(cause);
                            }
                        }
                    }
                    entry.phase.set(Phase::Active { flight, stopping });
                    if let Some(cause) = rejected {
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
    fn stop(
        &mut self,
        driver: &mut driver::Context<'_, 'd>,
    ) -> Result<flight::cancel::Outcome, flight::cancel::Failure> {
        match self {
            Self::Open(flight) => flight.try_stop(driver),
            Self::Read(flight) | Self::Watch(flight) => flight.try_stop(driver),
            Self::Metadata(flight, _) => flight.try_stop(driver),
        }
    }

    fn retire(self, free: &mut Option<Box<raw::Scratch>>) {
        if let Self::Metadata(flight, scratch) = self {
            drop(flight);
            raw::Scratch::release(free, scratch);
        }
    }
}

impl<'d, ID: Identity, R: Return> dispatch::raw::Install<'d> for Reader<'_, 'd, ID, R> {
    fn install(self: pin::Pin<&mut Self>) {
        self.port.accepting.set(true);
    }
}

impl<'d, ID: Identity, R: Return<Item: Target>> executor::raw::Finishes<'d, Self>
    for Reader<'_, 'd, ID, R>
{
    fn call<'app, 'finish, 'owner, 'epoch>(
        finish: executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self>,
    ) -> executor::raw::Finish<'app, 'finish, 'owner, 'epoch, 'd, Self> {
        let (mut owner, install, proof) = finish.into_parts();
        let this = owner.as_mut().get_mut();
        this.port.accepting.set(false);
        this.closing = None;
        let port = this.port;
        for slot in port.slots.iter() {
            if slot.get::<FREE>().is_some() {
                continue;
            }
            match slot.state().phase.replace(Phase::Queued) {
                Phase::Queued => {
                    this.fail(&slot, Error::Shutdown);
                }
                Phase::Active { flight, .. } => {
                    flight.retire(&mut this.free);
                    this.fail(&slot, Error::Shutdown);
                }
                Phase::Done => slot.state().phase.set(Phase::Done),
            }
        }
        executor::raw::Finish::new(owner, install, proof)
    }
}
