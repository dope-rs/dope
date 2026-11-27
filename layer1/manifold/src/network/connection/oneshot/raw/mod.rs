use std::{convert, mem::MaybeUninit, ptr};

use dope_core::{
    driver,
    driver::{
        life, result,
        retained::flight::{self, cancel},
        route,
        route::{Identity, indices, table},
        schedule::clock,
    },
    io::{
        self,
        event::{
            Member,
            net::{connect, send, socket::Completion},
        },
        fd::{handles, outbound},
        socket,
    },
};
use o3::{
    depot,
    depot::{
        arena::slab::{self, entries, external::errors, lookup},
        heap::keyed,
        index,
        queue::indexed::{exact, fifo},
    },
    mem::slot,
};

use crate::network::connection::oneshot::{
    Busy, Cancellation, Dispatch, Error, Pool, Progress, Request, Unsent, routes,
};
use dope_net::link::egress::data;
mod cell;

pub(in crate::network::connection::oneshot) use cell::Cell;
use cell::Phase;

pub(super) struct Access<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> {
    index: routes::Index,
    slot: route::raw::Slot<'a, Cell<'d, A, P, B>, ID>,
    routes: &'a routes::Routes<'d, ID>,
    retry: &'a mut fifo::List<routes::Local<'d, ID>, indices::SlotIndex>,
    flights: &'a flight::Slots<'d, ID>,
    deadlines: &'a mut keyed::Min<routes::Index, routes::Due<'d>>,
}

impl<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> Access<'a, 'd, ID, A, P, B>
where
    B: data::raw::StableOwner<'d>,
{
    pub(super) fn new(live: Allocated<'a, 'd, ID, A, P, B>) -> Self {
        let (pool, index) = live.into_inner();
        // SAFETY: the consumed Pool admission retains its actual slots allocation.
        let slot = unsafe { depot::raw::Proof::new((pool.slots.raw(), index.local())) }.into();
        Self {
            index,
            slot,
            routes: &pool.routes,
            retry: &mut pool.retries,
            flights: &pool.flights,
            deadlines: &mut pool.deadlines,
        }
    }

    pub(super) fn send(
        self,
        fds: &outbound::Reserved<'d, ID>,
        req: Request<'d, A, P, B>,
        driver: &mut driver::Local<'d>,
    ) -> Dispatch<Request<'d, A, P, B>> {
        let vacant = match self.slot.vacancy() {
            Ok(vacant) => vacant,
            Err(slab::Vacancy::Full) => {
                return Dispatch::Unsent(Unsent::Busy {
                    request: req,
                    cause: Busy::Slot,
                });
            }
            Err(slab::Vacancy::IdentityExhausted) => {
                return Dispatch::Unsent(Unsent::Exhausted(req, errors::Exhausted));
            }
        };
        let local = self.routes.bind(self.index, vacant.key().generation());
        let target = local.physical();
        let fd = match fds.bind(target) {
            Ok(fd) => fd,
            Err(slab::Vacancy::Full) => {
                return Dispatch::Unsent(Unsent::Busy {
                    request: req,
                    cause: Busy::Descriptor,
                });
            }
            Err(slab::Vacancy::IdentityExhausted) => {
                return Dispatch::Unsent(Unsent::Exhausted(req, errors::Exhausted));
            }
        };
        let socket = req.address.stream_spec();
        let open = match handles::Creation::try_new(driver, self.flights, fd, socket) {
            Ok(open) => open,
            Err(error) => {
                return Dispatch::Unsent(match error.cause() {
                    result::SubmitCause::Full => Unsent::Busy {
                        request: req,
                        cause: Busy::Submit(error),
                    },
                    result::SubmitCause::IdentityExhausted => Unsent::Rejected {
                        request: req,
                        cause: error,
                    },
                });
            }
        };
        let Request {
            address,
            options,
            authority,
            payload,
            connect_deadline,
            send_window,
        } = req;
        // SAFETY: this Pool constructs both extents from cap and retains them;
        // the actual vacancy admits index in their shared physical domain.
        let deadline =
            unsafe { depot::raw::Proof::new(((self.deadlines, vacant), self.index)) }.into();
        deadline
            .replace(routes::Due::Connect {
                epoch: local.parts().epoch(),
                at: connect_deadline,
            })
            .stage(Cell {
                authority: Some(authority),
                address,
                phase: cell::State::new(open, send_window, options),
                payload,
                offset: 0,
            })
            .publish();
        Dispatch::Sent
    }

    /// Releases an accessible owner; empty or leaked-borrow positions retain none
    /// that this exclusive scan can reach.
    pub(super) fn finish(self) -> Option<A> {
        match Entry::try_at(self) {
            Ok(entry) => entry.take::<true>(),
            Err(
                lookup::Error::Free { .. }
                | lookup::Error::Reserved { .. }
                | lookup::Error::Index { .. }
                | lookup::Error::Retired { .. }
                | lookup::Error::Busy { .. },
            ) => None,
        }
    }
}

pub(super) struct Entry<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> {
    current: table::Current<'a, Cell<'d, A, P, B>, ID>,
    local: routes::Local<'d, ID>,
    retry: exact::Entry<'a, routes::Local<'d, ID>, indices::SlotIndex>,
    flights: &'a flight::Slots<'d, ID>,
    deadlines: &'a mut keyed::Min<routes::Index, routes::Due<'d>>,
}

impl<'a, 'd, ID: Identity, A: 'd, P, B: 'd> Entry<'a, 'd, ID, A, P, B>
where
    P: socket::Prepared,
    B: data::raw::StableOwner<'d>,
{
    pub(super) fn for_completion<C: route::kind::Class>(
        pool: &'a mut Pool<'d, ID, A, P, B>,
        target: route::Erased<'d, C, impl route::Selection>,
    ) -> Option<Self> {
        let index = pool.routes.index_of(target)?;
        // SAFETY: this pool's segment admitted the completion's physical slot.
        let access = Access::new(unsafe { depot::raw::Proof::new((pool, index)) });
        Self::try_new(access, target.epoch()).ok()
    }

    pub(super) fn try_new(
        access: Access<'a, 'd, ID, A, P, B>,
        epoch: route::Epoch,
    ) -> Result<Self, errors::Lookup<route::Epoch, ID, ()>> {
        use o3::depot::raw::Proof;
        let current = access.slot.try_key(epoch)?;
        let local = access.routes.bind(access.index, epoch);
        // SAFETY: Pool constructs and retains both fixed extents from one capacity;
        // Current proves this local position before the paired FIFO projection.
        let retry = unsafe { Proof::new((access.retry, access.index.local())) }.into();
        Ok(Self {
            current,
            local,
            retry,
            flights: access.flights,
            deadlines: access.deadlines,
        })
    }

    pub(super) fn socket(
        mut self,
        done: slot::Occupied<'_, Completion<'d>>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Progress<A> {
        use dope_core::io::event::net::socket::{Failure, Outcome};

        let cell = self.current.get_mut();
        let phase = &raw mut cell.phase.kind;
        if !matches!(cell.phase.kind, Phase::Creating) {
            return Progress::Idle;
        }
        // SAFETY: Creating retains the original native field and unchanged Config.
        let socket = unsafe { &mut *cell.phase.native.creating };
        let options = unsafe { &cell.phase.detail.connect.options };
        let (token, outcome) = Completion::consume(done);
        let socket = unsafe {
            slot::Vacant::new(
                &mut *ptr::from_mut(socket).cast::<MaybeUninit<handles::Creation<'d>>>(),
            )
            .assume_init()
        };
        let fd = match outcome {
            Outcome::Created(made) => match handles::CreatedSlot::join(made, socket, token) {
                Ok(fd) => fd,
                Err(socket) => {
                    drop(socket.into_uninit());
                    return Progress::Idle;
                }
            },
            Outcome::Failed(cause) => {
                if !socket.matches(token) {
                    drop(socket.into_uninit());
                    return Progress::Idle;
                }
                handles::Creation::detach(socket);
                return self.finish_done(Err(match cause {
                    Failure::Create(error) => Error::Socket(error),
                    Failure::Retired => Error::Abandoned,
                }));
            }
        };
        if cell.authority.is_none() {
            drop(fd.into_uninit());
            return self.finish(Err(Error::Abandoned), driver);
        }
        // SAFETY: the exclusive Current retains both native payload and address.
        let result = unsafe {
            Self::dial(
                phase,
                fd,
                options,
                &cell.address,
                self.local.physical(),
                self.flights,
                driver.context(),
            )
        };
        match result {
            Ok(()) => Progress::Pending,
            Err(socket::pending::Cause::Submit(error))
                if error.cause() == result::SubmitCause::Full =>
            {
                self.defer();
                Progress::Pending
            }
            Err(cause) => {
                let error = match cause {
                    socket::pending::Cause::Submit(error) => Error::Submit(error),
                    socket::pending::Cause::Option(error) => Error::Option(error),
                };
                self.finish(Err(error), driver)
            }
        }
    }

    // The phase payload retains Creation's complete native extent and the
    // unchanged Config tail. The phase byte and native field are disjoint.
    unsafe fn dial(
        phase: *mut Phase,
        fd: slot::Occupied<'_, handles::Descriptor<'d>>,
        options: &socket::option::Set,
        address: &P,
        target: route::Target<'d, ID>,
        flights: &flight::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), socket::pending::Cause> {
        // SAFETY: the original Cell retains the address until terminal completion.
        let result = unsafe {
            dope_core::driver::retained::raw::connect(
                driver, flights, target, &fd, options, address,
            )
        };
        match result {
            Ok(flight) => {
                // SAFETY: the original native extent is size/alignment checked.
                drop(unsafe { socket::pending::Connection::install(fd, flight) }.into_uninit());
                unsafe { phase.write(Phase::Connecting) };
                Ok(())
            }
            Err(cause) => {
                drop(fd.into_uninit());
                unsafe { phase.write(Phase::ConnectRetry) };
                Err(cause)
            }
        }
    }

    pub(super) fn try_at(
        access: Access<'a, 'd, ID, A, P, B>,
    ) -> Result<Self, lookup::Error<(), convert::Infallible>> {
        use o3::depot::raw::Proof;
        let current = access.slot.try_entry()?;
        let local = access.routes.bind(access.index, current.key().epoch());
        // SAFETY: the original Pool retains matching immutable allocation extents,
        // and Current preserves this selected physical slot through projection.
        let retry = unsafe { Proof::new((access.retry, access.index.local())) }.into();
        Ok(Self {
            current,
            local,
            retry,
            flights: access.flights,
            deadlines: access.deadlines,
        })
    }

    pub(super) fn connect<'event, K: route::Selection>(
        mut self,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Progress<A>, Member<'event, 'd, connect::Completion<'d>, K>> {
        let now = driver.driver_ref().clock().now();
        let cell = self.current.get_mut();
        let phase = &raw mut cell.phase.kind;
        if !matches!(cell.phase.kind, Phase::Connecting) {
            return Err(done);
        }
        // SAFETY: the selected phase owns Connection and the original Config.
        let pending = unsafe { &mut *cell.phase.native.connecting };
        let send_window = unsafe { cell.phase.detail.connect.send_window };
        // SAFETY: Current owns this exact initialized native field.
        let pending = unsafe {
            slot::Vacant::new(
                &mut *ptr::from_mut(pending).cast::<MaybeUninit<socket::pending::Connection<'d>>>(),
            )
            .assume_init()
        };
        let (fd, outcome) = match socket::pending::Connection::complete(pending, done.get()) {
            Ok(done) => done,
            Err(pending) => {
                drop(pending.into_uninit());
                return Err(done);
            }
        };
        if let Err(error) = outcome {
            drop(fd.into_uninit());
            return Ok(self.finish(Err(error.into()), driver));
        }
        if cell.authority.is_none() {
            drop(fd.into_uninit());
            return Ok(self.finish(Err(Error::Abandoned), driver));
        }
        let until = match now.try_add(send_window) {
            Ok(until) => until,
            Err(error) => {
                drop(fd.into_uninit());
                return Ok(self.finish(Err(Error::SendDeadlineOverflow(error)), driver));
            }
        };
        let sent = Self::transmit(
            &cell.payload,
            cell.offset,
            &fd,
            self.local.physical(),
            self.flights,
            driver.context(),
        );
        drop(fd.into_uninit());
        unsafe { phase.write(Phase::SendRetry) };
        let epoch = self.local.parts().epoch();
        // SAFETY: this is the same Current and its owning deadline heap.
        let deadline = unsafe {
            depot::raw::Proof::new(((&mut *self.deadlines, self.current), self.local.index()))
        }
        .into();
        self.current = deadline.replace(routes::Due::Send { epoch, at: until });
        Ok(match self.submitted(sent, driver) {
            Ok(progress) => progress,
            Err(_) => Progress::Pending,
        })
    }

    pub(super) fn send<'event, K: route::Selection>(
        mut self,
        done: Member<'event, 'd, send::Completion<'d>, K>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Progress<A>, Member<'event, 'd, send::Completion<'d>, K>> {
        let cell = self.current.get_mut();
        let phase = &raw mut cell.phase.kind;
        if !matches!(cell.phase.kind, Phase::Sending) {
            return Err(done);
        }
        // SAFETY: Sending owns its descriptor/Flight and initialized byte count.
        let sending = unsafe { &mut *cell.phase.native.sending };
        if !sending.flight.matches(done.get().token()) {
            return Err(done);
        }
        let fd = &sending.fd;
        let bound = unsafe { cell.phase.detail.bytes };
        // SAFETY: the matching terminal completion ends this original Flight;
        // the descriptor prefix stays initialized and owned by SendRetry.
        unsafe {
            ptr::drop_in_place(&raw mut sending.flight);
            phase.write(Phase::SendRetry);
        }
        let bytes = match done.get().outcome() {
            Ok(bytes) => bytes,
            Err(error) => {
                return Ok(self.finish(Err(Error::Send(error)), driver));
            }
        };
        if bytes.is_zero() || bytes > dope_core::io::transfer::Len::from_nonzero(bound) {
            return Ok(self.finish(
                Err(Error::SendAmount {
                    observed: bytes,
                    submitted: bound,
                }),
                driver,
            ));
        }
        cell.offset += bytes.into_raw();
        if cell.authority.is_none() {
            return Ok(self.finish(Err(Error::Abandoned), driver));
        }
        // SAFETY: the same native prefix is initialized and retained by Current.
        let sent = Self::transmit(
            &cell.payload,
            cell.offset,
            fd,
            self.local.physical(),
            self.flights,
            driver.context(),
        );
        Ok(match self.submitted(sent, driver) {
            Ok(progress) => progress,
            Err(_) => Progress::Pending,
        })
    }

    fn transmit(
        payload: &B,
        offset: usize,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
        flights: &flight::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<crate::network::wire::send::Submitted<'d>>, result::SubmitError> {
        use crate::network::wire::send::{Plain, raw::Payload as _};

        // SAFETY: only exact accepted CQ prefixes advance offset; StableOwner
        // retains this admitted tail in the original Cell through completion.
        let tail = unsafe { payload.as_ref().get_unchecked(offset..) };
        unsafe { Plain::proven(tail).submit(fd, target, flights, &mut *driver) }
    }

    fn submitted(
        mut self,
        sent: Result<Option<crate::network::wire::send::Submitted<'d>>, result::SubmitError>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Progress<A>, result::SubmitError> {
        let state = &mut self.current.get_mut().phase;
        let phase = &raw mut state.kind;
        match sent {
            Ok(None) => Ok(self.finish(Ok(()), driver)),
            Ok(Some(crate::network::wire::send::Submitted { bytes, flight })) => {
                // SAFETY: the native union retains its descriptor prefix. Install
                // only the vacant Flight and Copy byte count before publishing Sending.
                unsafe {
                    let sending = (&raw mut state.native.sending).cast::<cell::Sending<'d>>();
                    (&raw mut (*sending).flight).write(flight);
                    (&raw mut state.detail.bytes).write(bytes);
                    phase.write(Phase::Sending);
                }
                Ok(Progress::Pending)
            }
            Err(error) if error.cause() == result::SubmitCause::Full => {
                self.defer();
                Err(error)
            }
            Err(error) => Ok(self.finish(Err(Error::Submit(error)), driver)),
        }
    }

    pub(super) fn cancel(
        mut self,
        reason: Cancellation,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Progress<A> {
        // SAFETY: Current and the heap remain borrowed from the same admitted Pool.
        let deadline = unsafe {
            depot::raw::Proof::new(((&mut *self.deadlines, self.current), self.local.index()))
        }
        .into();
        self.current = deadline.clear();
        let Some(owner) = self.current.get_mut().authority.take() else {
            return Progress::Idle;
        };
        let error = match self.stop(driver) {
            Err(cancel::Error::Rejected(failure)) => Error::Cancellation((reason, failure)),
            Ok(()) | Err(cancel::Error::Full(_)) => reason.into(),
        };
        Progress::Complete {
            authority: owner,
            result: Err(error),
        }
    }

    fn stop(mut self, driver: &mut life::Lifecycle<'d, impl io::Report>) -> Result<(), cancel::Error> {
        let phase = &mut self.current.get_mut().phase;
        let result = match phase.kind {
            // SAFETY: each phase names its initialized native cancellation owner.
            Phase::Creating => unsafe { (&mut *phase.native.creating).try_cancel(driver.context()) },
            Phase::Connecting => unsafe { (&mut *phase.native.connecting).try_cancel(driver.context()) },
            Phase::Sending => unsafe {
                (&mut *phase.native.sending)
                    .flight
                    .try_cancel(driver.context())
                    .map(|_| ())
            },
            Phase::ConnectRetry | Phase::SendRetry => {
                // Cancellation removed the deadline before taking authority.
                Self::close(
                    self.current,
                    self.retry,
                    self.local,
                    Err(Error::Abandoned),
                    driver,
                );
                return Ok(());
            }
        };
        match result {
            Err(cancel::Error::Full(_)) => self.defer(),
            Err(cancel::Error::Rejected(failure)) => {
                self.retry.unlink(self.local);
                driver.rejected(failure);
            }
            Ok(()) => {}
        }
        result
    }

    fn defer(mut self) {
        self.retry.schedule(self.local);
    }

    fn finish(
        self,
        result: Result<(), Error>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Progress<A> {
        // SAFETY: Current and the heap remain borrowed from the same admitted Pool.
        let deadline =
            unsafe { depot::raw::Proof::new(((self.deadlines, self.current), self.local.index())) }
                .into();
        Self::close(deadline.clear(), self.retry, self.local, result, driver)
    }

    fn close(
        mut current: table::Current<'a, Cell<'d, A, P, B>, ID>,
        mut retry: exact::Entry<'a, routes::Local<'d, ID>, indices::SlotIndex>,
        local: routes::Local<'d, ID>,
        result: Result<(), Error>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Progress<A> {
        retry.unlink(local);
        // SAFETY: the terminal transition retains only its descriptor prefix;
        // Current keeps the complete Cell until payload and descriptor are consumed.
        let owner = unsafe {
            slot::Vacant::new(
                &mut *ptr::from_mut(current.get_mut()).cast::<MaybeUninit<Cell<'d, A, P, B>>>(),
            )
            .assume_init()
        };
        let authority = unsafe { Cell::close(owner, driver) };
        current.forget();
        match authority {
            Some(authority) => Progress::Complete { authority, result },
            None => Progress::Idle,
        }
    }

    fn take<const NATIVE: bool>(mut self) -> Option<A> {
        // SAFETY: Current and the heap remain borrowed from the same admitted Pool.
        let deadline = unsafe {
            depot::raw::Proof::new(((&mut *self.deadlines, self.current), self.local.index()))
        }
        .into();
        self.current = deadline.clear();
        self.retry.unlink(self.local);
        // SAFETY: quiescent finish retains active native; creation failure has
        // already detached it. The private const selects that consuming caller.
        let owner = unsafe {
            slot::Vacant::new(
                &mut *ptr::from_mut(self.current.get_mut())
                    .cast::<MaybeUninit<Cell<'d, A, P, B>>>(),
            )
            .assume_init()
        };
        let authority = Cell::consume::<NATIVE>(owner);
        self.current.forget();
        authority
    }

    fn finish_done(self, result: Result<(), Error>) -> Progress<A> {
        match self.take::<false>() {
            Some(authority) => Progress::Complete { authority, result },
            None => Progress::Idle,
        }
    }

    pub(super) fn expire(
        self,
        now: clock::Moment<'d>,
        due: routes::Due<'d>,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Progress<A> {
        self.cancel(due.timeout(now), driver)
    }

    pub(super) fn retry(
        mut self,
        driver: &mut life::Lifecycle<'d, impl io::Report>,
    ) -> Result<Progress<A>, result::SubmitError> {
        let cell = self.current.get_mut();
        if cell.authority.is_none() {
            return match self.stop(driver) {
                Err(cancel::Error::Full(full)) => Err(full.into()),
                Ok(()) | Err(cancel::Error::Rejected(_)) => Ok(Progress::Pending),
            };
        }
        let phase = &raw mut cell.phase.kind;
        match cell.phase.kind {
            Phase::ConnectRetry => {
                // SAFETY: ConnectRetry retains the original descriptor prefix
                // and unchanged Config, within the same complete native extent.
                let options = unsafe { &cell.phase.detail.connect.options };
                let fd = unsafe {
                    slot::Vacant::new(
                        &mut *(&raw mut cell.phase.native.descriptor)
                            .cast::<MaybeUninit<handles::Descriptor<'d>>>(),
                    )
                    .assume_init()
                };
                let result = unsafe {
                    Self::dial(
                        phase,
                        fd,
                        options,
                        &cell.address,
                        self.local.physical(),
                        self.flights,
                        driver.context(),
                    )
                };
                match result {
                    Ok(()) => Ok(Progress::Pending),
                    Err(socket::pending::Cause::Submit(error))
                        if error.cause() == result::SubmitCause::Full =>
                    {
                        self.defer();
                        Err(error)
                    }
                    Err(cause) => {
                        let error = match cause {
                            socket::pending::Cause::Submit(error) => Error::Submit(error),
                            socket::pending::Cause::Option(error) => Error::Option(error),
                        };
                        Ok(self.finish(Err(error), driver))
                    }
                }
            }
            Phase::SendRetry => {
                // SAFETY: this phase owns exactly the native descriptor prefix.
                let fd = unsafe { &*cell.phase.native.descriptor };
                let sent = Self::transmit(
                    &cell.payload,
                    cell.offset,
                    fd,
                    self.local.physical(),
                    self.flights,
                    driver.context(),
                );
                self.submitted(sent, driver)
            }
            Phase::Creating | Phase::Connecting | Phase::Sending => Ok(Progress::Idle),
        }
    }
}

type Allocated<'a, 'd, ID, A, P, B> = depot::raw::Proof<
    (&'a mut Pool<'d, ID, A, P, B>, routes::Index),
    index::Initialized<entries::Allocated>,
>;

/// Retained operations on one exact installed pool and its driver turn.
pub struct Io<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd, R>
where
    B: data::raw::StableOwner<'d>,
{
    pool: &'a mut Pool<'d, ID, A, P, B>,
    driver: &'a mut life::Lifecycle<'d, R>,
}

impl<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd, R> Io<'a, 'd, ID, A, P, B, R>
where
    B: data::raw::StableOwner<'d>,
    R: io::Report,
{
    /// # Safety
    /// This pool belongs to `driver`'s installed owner; retain its fixed backing,
    /// addresses and payloads until completion or quiescence, beyond this access.
    pub unsafe fn new(
        pool: &'a mut Pool<'d, ID, A, P, B>,
        driver: &'a mut life::Lifecycle<'d, R>,
    ) -> Self {
        Self { pool, driver }
    }

    pub fn socket(&mut self, done: slot::Occupied<'_, Completion<'d>>) -> Progress<A> {
        let Some(entry) = Entry::for_completion(self.pool, done.token()) else {
            drop(done);
            return Progress::Idle;
        };
        entry.socket(done, self.driver)
    }

    pub fn connect<'event, K: route::Selection>(
        &mut self,
        done: Member<'event, 'd, connect::Completion<'d>, K>,
    ) -> Result<Progress<A>, Member<'event, 'd, connect::Completion<'d>, K>> {
        let Some(entry) = Entry::for_completion(self.pool, done.get().token()) else {
            return Err(done);
        };
        entry.connect(done, self.driver)
    }

    pub fn send<'event, K: route::Selection>(
        &mut self,
        done: Member<'event, 'd, send::Completion<'d>, K>,
    ) -> Result<Progress<A>, Member<'event, 'd, send::Completion<'d>, K>> {
        let Some(entry) = Entry::for_completion(self.pool, done.get().token()) else {
            return Err(done);
        };
        entry.send(done, self.driver)
    }

    /// Retries one operation; a full submission queue retains it for a later turn.
    pub fn retry_one(&mut self) -> Result<Progress<A>, result::SubmitError> {
        let Some(local) = self.pool.retries.pop_front() else {
            return Ok(Progress::Idle);
        };
        // SAFETY: this exact Pool's retry queue retained the admitted position.
        let access =
            Access::new(unsafe { depot::raw::Proof::new((&mut *self.pool, local.index())) });
        match Entry::try_new(access, local.parts().epoch()) {
            Ok(entry) => entry.retry(self.driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Ok(Progress::Idle)
            }
        }
    }
}
