use dope_core::dope_sys::engine::admit;
use std::{convert, mem};
use {
    dope_core::{dope_sys::io::reactor::event::Report, driver::route::kind::Class},
    o3::base::num::Epoch,
};

use dope_core::{
    driver::{
        self, life, result,
        retained::flight,
        route::{self, Identity},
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
    heap::keyed,
    index::Initialized,
    map,
    queue::indexed::exact,
};

use crate::network::conn::oneshot::{Cancellation, Deadlines, Error, Index, Progress, routes};
use dope_net::link::egress::data;
mod cell;
mod io;
mod pool;
pub use io::Io;
pub use pool::Pool;

pub(in crate::network::conn::oneshot) use cell::Cell;
use cell::State;

type Slot<'a, T, ID> =
    depot::raw::Proof<(&'a shared::Storage<T, Epoch, ID>, u32), Initialized<Allocated>>;
type Occupied<'a, T, ID> = external::Occupied<'a, T, Epoch, ID, Interior<true>>;

pub(super) struct Access<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> {
    slot: Slot<'a, Cell<'d, A, P, B>, ID>,
    position: Position<'a, 'd, ID>,
}

struct Position<'a, 'd, ID: Identity> {
    index: Index,
    routes: &'a routes::Routes<'d, ID>,
    retry: exact::Entry<'a, routes::Local<'d, ID>>,
    flights: &'a flight::raw::Slots<'d, ID>,
    deadlines: &'a mut Deadlines<'d>,
}

impl<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> Access<'a, 'd, ID, A, P, B>
where
    B: data::StableOwner<'d>,
{
    fn new(pool: &'a mut Pool<'d, ID, A, P, B>, index: Index) -> Option<Self> {
        let row = pool.slots.at(index.local.get() - 1)?;
        Some(Self::from_row(
            row,
            index,
            &pool.routes,
            &pool.flights,
            &mut pool.deadlines,
        ))
    }

    fn from_row(
        row: external::Position<'a, Cell<'d, A, P, B>, Epoch, ID, routes::Local<'d, ID>>,
        index: Index,
        routes: &'a routes::Routes<'d, ID>,
        flights: &'a flight::raw::Slots<'d, ID>,
        times: &'a mut Deadlines<'d>,
    ) -> Self {
        Self {
            slot: row.slot,
            position: Position {
                index,
                routes,
                retry: row.retry,
                flights,
                deadlines: times,
            },
        }
    }

    pub(super) fn finish(self) -> Option<A> {
        match Entry::try_at(self) {
            Ok(entry) => entry.take(),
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
        Entry {
            current,
            local,
            retry: self.retry,
            flights: self.flights,
            deadlines: self.deadlines,
        }
    }
}

pub(super) struct Entry<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd> {
    current: Occupied<'a, Cell<'d, A, P, B>, ID>,
    local: routes::Local<'d, ID>,
    retry: exact::Entry<'a, routes::Local<'d, ID>>,
    flights: &'a flight::raw::Slots<'d, ID>,
    deadlines: &'a mut Deadlines<'d>,
}

impl<'a, 'd, ID: Identity, A: 'd, P, B: 'd> Entry<'a, 'd, ID, A, P, B>
where
    P: socket::Prepared,
    B: data::StableOwner<'d>,
{
    pub(super) fn for_event<C: Class>(
        pool: &'a mut Pool<'d, ID, A, P, B>,
        target: route::Erased<'d, C, impl route::Selection>,
    ) -> Option<Self> {
        let index = pool.routes.index_of(target)?;
        let access = Access::new(pool, index)?;
        Self::try_new(access, target.epoch()).ok()
    }

    pub(super) fn try_new(
        access: Access<'a, 'd, ID, A, P, B>,
        epoch: Epoch,
    ) -> Result<Self, errors::Lookup<Epoch, ID, ()>> {
        let current = Occupied::try_bound(access.slot, epoch)?;
        Ok(access.position.bind(current, epoch))
    }

    fn control<'s>(&'s self, driver: &'s mut driver::Local<'d>) -> &'s mut cell::Control<'d, A> {
        driver
            .region_token()
            .borrow_mut(&self.current.get().control)
    }

    fn dial(
        mut self,
        fd: handles::Descriptor<'d>,
        config: cell::Config,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, result::SubmitError> {
        let cell = self.current.get();
        let result = unsafe {
            self.flights.try_connect(
                driver.context(),
                self.local.physical(),
                fd,
                &config.options,
                &cell.address,
            )
        };
        let phase = &mut driver
            .context()
            .region_token()
            .borrow_mut(&cell.control)
            .phase;
        match result {
            Ok(owner) => {
                *phase = State::Connecting(owner, config.send_window);
                Ok(Progress::Pending)
            }
            Err(rejected) => {
                let (fd, cause) = rejected.into_parts();
                let error = match cause {
                    pending::Cause::Submit(error) if error.cause() == result::SubmitCause::Full => {
                        *phase = State::ConnectRetry(fd, config);
                        self.retry.schedule::<true>(self.local);
                        return Err(error);
                    }
                    pending::Cause::Submit(error) => Error::Submit(error),
                    pending::Cause::Option(error) => Error::Option(error),
                };
                Ok(self.finish(Err(error), fd, driver))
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
        mut self,
        fd: handles::Descriptor<'d>,
        offset: usize,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, result::SubmitError> {
        use socket::{msg::Payload as _, raw::Endpoint as _};

        let cell = self.current.get();
        let bytes = cell.payload.as_ref();
        let Some(tail) = bytes.get(offset..) else {
            let error = Error::SendOffset(depot::Bounds {
                index: offset,
                capacity: bytes.len(),
            });
            return Ok(self.finish(Err(error), fd, driver));
        };
        let input = transfer::View::prefix(tail);
        let Some(bytes) = input.nonzero() else {
            return Ok(self.finish(Ok(()), fd, driver));
        };
        let (token, sender) = driver.context().sender();
        let phase = &mut token.borrow_mut(&cell.control).phase;
        let sent = unsafe { fd.submit_send(sender, self.flights, self.local.physical(), input) };
        match sent {
            Ok(flight) => {
                *phase = State::Sending(fd, flight, bytes, offset);
                Ok(Progress::Pending)
            }
            Err(error) if error.cause() == result::SubmitCause::Full => {
                *phase = State::SendRetry(fd, offset);
                self.retry.schedule::<true>(self.local);
                Err(error)
            }
            Err(error) => Ok(self.finish(Err(Error::Submit(error)), fd, driver)),
        }
    }

    pub(super) fn cancel(
        self,
        reason: Cancellation,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        let control = self.control(driver.context());
        let Some(owner) = control.authority.take() else {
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
    ) -> Result<(), admit::Error<crate::CancelReject>> {
        let (token, sender) = driver.context().sender();
        let phase = &mut token.borrow_mut(&self.current.get().control).phase;
        let result = match phase {
            State::Creating(socket, _) => socket.try_cancel(sender),
            State::Connecting(owner, _) => owner.try_cancel(sender),
            State::Sending(_, flight, ..) => flight.try_cancel(sender).map(drop),
            _ => {
                let fd = match mem::take(phase) {
                    State::ConnectRetry(fd, _) | State::SendRetry(fd, _) => fd,
                    _ => unreachable!("phase"),
                };
                self.discard();
                driver.release(fd);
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
        match self.deadlines.try_entry(self.local.index()) {
            Ok(map::Entry::Occupied(row)) => {
                row.remove();
            }
            Ok(map::Entry::Vacant(_))
            | Err(keyed::Error::Conflict { .. } | keyed::Error::OutOfRange { .. }) => {}
        }
    }

    fn finish(
        mut self,
        result: Result<(), Error>,
        fd: handles::Descriptor<'d>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        self.clear_due();
        self.release(result, fd, driver)
    }

    fn release(
        self,
        result: Result<(), Error>,
        fd: handles::Descriptor<'d>,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Progress<A> {
        let owner = self.detach();
        driver.release(fd);
        match owner {
            Some(value) => Progress::Complete {
                authority: value,
                result,
            },
            None => Progress::Idle,
        }
    }

    fn take(mut self) -> Option<A> {
        self.clear_due();
        self.detach()
    }

    fn detach(mut self) -> Option<A> {
        let value = self.current.get_mut().control.get_mut().authority.take();
        self.discard();
        value
    }

    fn discard(mut self) {
        self.retry.unlink(self.local);
        self.current.discard();
    }

    pub(super) fn retry(
        self,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Result<Progress<A>, result::SubmitError> {
        let cell = self.control(driver.context());
        if cell.authority.is_none() {
            return match self.stop(driver) {
                Err(admit::Error::Full(full)) => Err(full.into()),
                Ok(()) | Err(admit::Error::Rejected(_)) => Ok(Progress::Pending),
            };
        }
        match mem::take(&mut cell.phase) {
            State::ConnectRetry(fd, config) => self.dial(fd, config, driver),
            State::SendRetry(fd, offset) => self.transmit(fd, offset, driver),
            other => {
                cell.phase = other;
                Ok(Progress::Idle)
            }
        }
    }
}
