use dope_core::dope_sys::engine::admit;
use std::{convert, ptr};
use {
    dope_core::{dope_sys::io::reactor::event::Report, driver::route::kind::Class},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        self, life, result,
        retained::flight,
        route::{self, Identity, indices},
    },
    io::{
        fd::handles,
        socket::{self, pending},
        transfer,
    },
};
use o3::depot::{
    self,
    arena::slab::{
        entries::{Allocated, Interior},
        external::{self, errors, shared},
        lookup,
    },
    heap,
    index::Initialized,
    queue::indexed::{exact, fifo},
};

use crate::network::conn::oneshot::{Cancellation, Deadlines, Error, Progress, routes};
use crate::network::wire::send;
use dope_net::link::egress::data;
mod cell;
mod io;
mod pool;
pub use io::Io;
pub use pool::Pool;

pub(in crate::network::conn::oneshot) use cell::Cell;
use cell::Phase;

type Slot<'a, T, ID> =
    depot::raw::Proof<(&'a shared::Storage<T, Epoch, ID>, u32), Initialized<Allocated>>;
type Occupied<'a, T, ID> = external::Occupied<'a, T, Epoch, ID, Interior<true>>;

pub(super) struct Access<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> {
    slot: Slot<'a, Cell<'d, A, P, B>, ID>,
    position: Position<'a, 'd, ID>,
}

struct Position<'a, 'd, ID: Identity> {
    index: routes::Index,
    routes: &'a routes::Routes<'d, ID>,
    retry: &'a mut fifo::List<routes::Local<'d, ID>, indices::SlotIndex>,
    flights: &'a flight::raw::Slots<'d, ID>,
    deadlines: &'a mut Deadlines<'d>,
}

impl<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> Access<'a, 'd, ID, A, P, B>
where
    B: data::raw::StableOwner<'d>,
{
    /// # Safety
    /// The index must come from this pool's segment or one of its retained queues.
    pub(super) unsafe fn new(pool: &'a mut Pool<'d, ID, A, P, B>, index: routes::Index) -> Self {
        // SAFETY: the consumed Pool admission retains its actual slots allocation.
        let slot = unsafe { depot::raw::Proof::new((&pool.slots, index.local().index().get())) };
        Self {
            slot,
            position: Position {
                index,
                routes: &pool.routes,
                retry: &mut pool.retries,
                flights: &pool.flights,
                deadlines: &mut pool.deadlines,
            },
        }
    }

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

impl<'a, 'd, ID: Identity> Position<'a, 'd, ID> {
    fn bind<A, P: socket::Prepared, B>(
        self,
        current: Occupied<'a, Cell<'d, A, P, B>, ID>,
        epoch: Epoch,
    ) -> Entry<'a, 'd, ID, A, P, B> {
        let local = self.routes.bind(self.index, epoch);
        // SAFETY: Pool retains the paired FIFO extent for this admitted position.
        let retry = unsafe { depot::raw::Proof::new((self.retry, self.index.local())) }.into();
        Entry {
            current,
            local,
            retry,
            flights: self.flights,
            deadlines: self.deadlines,
        }
    }
}

pub(super) struct Entry<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> {
    current: Occupied<'a, Cell<'d, A, P, B>, ID>,
    local: routes::Local<'d, ID>,
    retry: exact::Entry<'a, routes::Local<'d, ID>, indices::SlotIndex>,
    flights: &'a flight::raw::Slots<'d, ID>,
    deadlines: &'a mut Deadlines<'d>,
}

impl<'a, 'd, ID: Identity, A: 'd, P, B: 'd> Entry<'a, 'd, ID, A, P, B>
where
    P: socket::Prepared,
    B: data::raw::StableOwner<'d>,
{
    pub(super) fn for_event<C: Class>(
        pool: &'a mut Pool<'d, ID, A, P, B>,
        target: route::Erased<'d, C, impl route::Selection>,
    ) -> Option<Self> {
        let index = pool.routes.index_of(target)?;
        // SAFETY: this pool's segment admitted the completion's physical slot.
        let access = unsafe { Access::new(pool, index) };
        Self::try_new(access, target.epoch()).ok()
    }

    pub(super) fn try_new(
        access: Access<'a, 'd, ID, A, P, B>,
        epoch: Epoch,
    ) -> Result<Self, errors::Lookup<Epoch, ID, ()>> {
        let current = Occupied::try_bound(access.slot, epoch)?;
        Ok(access.position.bind(current, epoch))
    }

    /// # Safety
    /// The state owns just its initialized descriptor and connect configuration.
    /// The address remains fixed until native completion.
    unsafe fn dial(
        state: &mut cell::State<'d>,
        address: &P,
        target: route::Target<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<(), pending::Cause> {
        // SAFETY: these are the active fields in the original cell.
        let result = unsafe {
            flights.try_connect(
                driver,
                target,
                &state.native.descriptor,
                &state.detail.connect.options,
                address,
            )
        };
        match result {
            Ok(flight) => {
                // SAFETY: the full union owns the same descriptor and vacant flight tail.
                unsafe {
                    pending::raw::Owner::install(&mut *(&raw mut state.native).cast(), flight)
                }
                .into_uninit();
                state.kind = Phase::Connecting;
                Ok(())
            }
            Err(cause) => {
                state.kind = Phase::ConnectRetry;
                Err(cause)
            }
        }
    }

    fn dialled(
        mut self,
        result: Result<(), pending::Cause>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, result::SubmitError> {
        match result {
            Ok(()) => Ok(Progress::Pending),
            Err(pending::Cause::Submit(error)) if error.cause() == result::SubmitCause::Full => {
                self.retry.schedule::<true>(self.local);
                Err(error)
            }
            Err(cause) => {
                let error = match cause {
                    pending::Cause::Submit(error) => Error::Submit(error),
                    pending::Cause::Option(error) => Error::Option(error),
                };
                Ok(self.finish(Err(error), driver))
            }
        }
    }

    pub(super) fn try_at(
        access: Access<'a, 'd, ID, A, P, B>,
    ) -> Result<Self, lookup::Error<(), convert::Infallible>> {
        let current = Occupied::allocated(access.slot)?;
        let epoch = current.key().generation();
        Ok(access.position.bind(current, epoch))
    }

    fn transmit(
        payload: &B,
        offset: usize,
        fd: &handles::Descriptor<'d>,
        target: route::Target<'d, ID>,
        flights: &flight::raw::Slots<'d, ID>,
        driver: &mut driver::Local<'d>,
    ) -> Result<Option<socket::raw::Submitted<'d>>, result::SubmitError> {
        use send::raw::Payload as _;

        // SAFETY: only exact accepted CQ prefixes advance offset; StableOwner
        // retains this admitted tail in the original Cell through completion.
        let tail = unsafe { payload.as_ref().get_unchecked(offset..) };
        unsafe { transfer::View::prefix(tail).submit(fd, target, flights, &mut *driver) }
    }

    fn submitted(
        mut self,
        sent: Result<Option<socket::raw::Submitted<'d>>, result::SubmitError>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, result::SubmitError> {
        let state = &mut self.current.get_mut().phase;
        let phase = &raw mut state.kind;
        match sent {
            Ok(None) => Ok(self.finish(Ok(()), driver)),
            Ok(Some(socket::raw::Submitted {
                remaining: bytes,
                flight,
            })) => {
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
                self.retry.schedule::<true>(self.local);
                Err(error)
            }
            Err(error) => Ok(self.finish(Err(Error::Submit(error)), driver)),
        }
    }

    pub(super) fn cancel(
        mut self,
        reason: Cancellation,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        self.clear_due();
        let Some(owner) = self.current.get_mut().authority.take() else {
            return Progress::Idle;
        };
        let error = match self.stop(driver) {
            Err(admit::Error::Rejected(ref failure)) => (reason, failure).into(),
            Ok(()) | Err(admit::Error::Full(_)) => reason.into(),
        };
        Progress::Complete {
            authority: owner,
            result: Err(error),
        }
    }

    fn stop(
        mut self,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<(), admit::Error<crate::CancelRejection>> {
        let phase = &mut self.current.get_mut().phase;
        let result = match phase.kind {
            // SAFETY: each phase names its initialized native cancellation owner.
            Phase::Creating => unsafe { &mut phase.native.creating }.try_cancel(driver.context()),
            Phase::Connecting => {
                unsafe { &mut phase.native.connecting }.try_cancel(driver.context())
            }
            Phase::Sending => unsafe { &mut phase.native.sending }
                .flight
                .try_cancel(driver.context())
                .map(drop),
            Phase::ConnectRetry | Phase::SendRetry => {
                self.close(Err(Error::Abandoned), driver);
                return Ok(());
            }
        };
        match result {
            Err(admit::Error::Full(_)) => self.retry.schedule::<true>(self.local),
            Err(admit::Error::Rejected(ref failure)) => {
                self.retry.unlink(self.local);
                driver.rejected(failure);
            }
            Ok(()) => {}
        }
        result
    }

    fn clear_due(&mut self) {
        // SAFETY: Current retains this Pool's admitted physical index in the
        // unchanged reverse-map extent, even after its deadline was consumed.
        let position = unsafe { self.deadlines.position(self.local.index()) };
        if position != u32::MAX {
            // SAFETY: the reverse map identifies this exact initialized member.
            unsafe { heap::raw::Source::remove(self.deadlines, position as usize) };
        }
    }

    fn finish(
        mut self,
        result: Result<(), Error>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        self.clear_due();
        self.close(result, driver)
    }

    fn close(
        mut self,
        result: Result<(), Error>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        self.retry.unlink(self.local);
        // SAFETY: the terminal transition retains only its descriptor prefix;
        // Current keeps the complete Cell until payload and descriptor are consumed.
        let value = unsafe { Cell::close(ptr::from_mut(self.current.get_mut()), driver) };
        self.current.forget();
        match value {
            Some(owner) => Progress::Complete {
                authority: owner,
                result,
            },
            None => Progress::Idle,
        }
    }

    fn take<const NATIVE: bool>(mut self) -> Option<A> {
        self.clear_due();
        self.retry.unlink(self.local);
        // SAFETY: quiescent finish retains active native; creation failure has
        // already detached it. The private const selects that consuming caller.
        let value = unsafe { Cell::consume::<NATIVE>(ptr::from_mut(self.current.get_mut())) };
        self.current.forget();
        value
    }

    pub(super) fn retry(
        mut self,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, result::SubmitError> {
        let cell = self.current.get_mut();
        if cell.authority.is_none() {
            return match self.stop(driver) {
                Err(admit::Error::Full(full)) => Err(full.into()),
                Ok(()) | Err(admit::Error::Rejected(_)) => Ok(Progress::Pending),
            };
        }
        match cell.phase.kind {
            Phase::ConnectRetry => {
                // SAFETY: ConnectRetry retains the descriptor, config and original address.
                let result = unsafe {
                    Self::dial(
                        &mut cell.phase,
                        &cell.address,
                        self.local.physical(),
                        self.flights,
                        driver.context(),
                    )
                };
                self.dialled(result, driver)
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
