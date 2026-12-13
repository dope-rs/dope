use crate::network::conn::oneshot::{self, Error, Progress, routes};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::{Connect, Report, kind},
    driver::{
        life, result,
        route::{self, Identity},
    },
    io::event::Entry,
    io::{
        event::{Member, net::socket::Failure},
        fd::handles,
        socket, transfer,
    },
};
use dope_net::link::egress::data;
use o3::{
    depot::{arena::slab::external::errors, map},
    mem::slot,
};
use std::mem;

type Completion<'event, 'd, C, O, K> = Member<'event, 'd, Entry<'d, C, O>, K>;

/// Retained operations on one exact installed pool and its driver turn.
pub struct Io<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd, R>
where
    B: data::StableOwner<'d>,
{
    pool: &'a mut oneshot::raw::Pool<'d, ID, A, P, B>,
    driver: &'a mut life::Lifecycle<'d, R>,
}

impl<'a, 'd, ID: Identity, A: 'd, P: socket::Prepared, B: 'd, R> Io<'a, 'd, ID, A, P, B, R>
where
    B: data::StableOwner<'d>,
    R: Report<Event = crate::Reported>,
{
    /// # Safety
    /// This pool belongs to `driver`'s installed owner; retain its fixed backing,
    /// addresses and payloads until completion or quiescence, beyond this access.
    pub unsafe fn new(
        pool: &'a mut oneshot::raw::Pool<'d, ID, A, P, B>,
        driver: &'a mut life::Lifecycle<'d, R>,
    ) -> Self {
        Self { pool, driver }
    }

    pub fn socket(
        &mut self,
        done: slot::Occupied<
            '_,
            Entry<'d, kind::Socket, Result<handles::CreatedSlot<'d>, Failure>>,
        >,
    ) -> Progress<A> {
        let Some(mut entry) = oneshot::raw::Entry::for_event(self.pool, done.token()) else {
            drop(done);
            return Progress::Idle;
        };
        let driver = &mut *self.driver;
        let cell = entry.current.get_mut();
        let (socket, config) = match mem::take(&mut cell.phase) {
            oneshot::raw::State::Creating(socket, config) => (socket, config),
            other => {
                cell.phase = other;
                return Progress::Idle;
            }
        };
        let (token, outcome) = Entry::<_, Result<_, _>>::consume(done);
        let fd = match outcome {
            Ok(made) => match handles::CreatedSlot::join(made, socket, token) {
                Ok(fd) => fd,
                Err(socket) => {
                    cell.phase = oneshot::raw::State::Creating(socket, config);
                    return Progress::Idle;
                }
            },
            Err(cause) => {
                if !socket.matches(token) {
                    cell.phase = oneshot::raw::State::Creating(socket, config);
                    return Progress::Idle;
                }
                socket.detach();
                let result = Err(match cause {
                    Failure::Create(error) => Error::Socket(error),
                    Failure::Retired => Error::Abandoned,
                });
                return match entry.take() {
                    Some(owner) => Progress::Complete {
                        authority: owner,
                        result,
                    },
                    None => Progress::Idle,
                };
            }
        };
        if cell.authority.is_none() {
            return entry.release(Err(Error::Abandoned), fd, driver);
        }
        entry.dial(fd, config, driver).unwrap_or(Progress::Pending)
    }

    pub fn connect<'event, K: route::Selection>(
        &mut self,
        done: Completion<'event, 'd, kind::Connect, Result<(), Connect>, K>,
    ) -> Result<Progress<A>, Completion<'event, 'd, kind::Connect, Result<(), Connect>, K>> {
        let Some(mut entry) = oneshot::raw::Entry::for_event(self.pool, done.get().token()) else {
            return Err(done);
        };
        let driver = &mut *self.driver;
        let now = driver.driver_ref().clock().now();
        let cell = entry.current.get_mut();
        let (pending, window) = match mem::take(&mut cell.phase) {
            oneshot::raw::State::Connecting(pending, window) => (pending, window),
            other => {
                cell.phase = other;
                return Err(done);
            }
        };
        let (fd, outcome) = match pending.complete(done.get()) {
            Ok(done) => done,
            Err(pending) => {
                cell.phase = oneshot::raw::State::Connecting(pending, window);
                return Err(done);
            }
        };
        if cell.authority.is_none() {
            return Ok(entry.release(Err(Error::Abandoned), fd, driver));
        }
        if let Err(error) = outcome {
            return Ok(entry.finish(Err(error.into()), fd, driver));
        }
        let until = match now.try_add(window) {
            Ok(until) => until,
            Err(error) => {
                return Ok(entry.finish(Err(Error::SendDeadlineOverflow(error)), fd, driver));
            }
        };
        let epoch = entry.local.parts().epoch();
        let row = match entry.deadlines.try_entry(entry.local.index()) {
            Ok(map::Entry::Occupied(row)) => row,
            Ok(map::Entry::Vacant(_)) => {
                return Ok(entry.release(Err(Error::Abandoned), fd, driver));
            }
            Err(error) => {
                return Ok(entry.release(Err(Error::Deadline(error)), fd, driver));
            }
        };
        row.replace(routes::Due::Send { epoch, at: until });
        Ok(entry.transmit(fd, 0, driver).unwrap_or(Progress::Pending))
    }

    pub fn send<'event, K: route::Selection>(
        &mut self,
        done: Completion<'event, 'd, kind::Send, Result<transfer::Len, Errno>, K>,
    ) -> Result<Progress<A>, Completion<'event, 'd, kind::Send, Result<transfer::Len, Errno>, K>>
    {
        let Some(mut entry) = oneshot::raw::Entry::for_event(self.pool, done.get().token()) else {
            return Err(done);
        };
        let driver = &mut *self.driver;
        let cell = entry.current.get_mut();
        let (fd, bound, offset) = match mem::take(&mut cell.phase) {
            oneshot::raw::State::Sending(fd, flight, bound, offset)
                if flight.matches(done.get().token()) =>
            {
                drop(flight);
                (fd, bound, offset)
            }
            other => {
                cell.phase = other;
                return Err(done);
            }
        };
        if cell.authority.is_none() {
            return Ok(entry.release(Err(Error::Abandoned), fd, driver));
        }
        let bytes = match done.get().outcome() {
            Ok(bytes) => bytes,
            Err(error) => {
                return Ok(entry.finish(Err(Error::Send(error)), fd, driver));
            }
        };
        if bytes.is_zero() || bytes > transfer::Len::from_nonzero(bound) {
            return Ok(entry.finish(
                Err(Error::SendAmount {
                    observed: bytes,
                    submitted: bound,
                }),
                fd,
                driver,
            ));
        }
        Ok(entry
            .transmit(fd, offset + bytes.into_raw(), driver)
            .unwrap_or(Progress::Pending))
    }

    /// Retries one operation; a full submission queue retains it for a later turn.
    pub fn retry_one(&mut self) -> Result<Progress<A>, result::SubmitError> {
        let Some((row, local)) = self.pool.slots.pop() else {
            return Ok(Progress::Idle);
        };
        let access = oneshot::raw::Access::from_row(
            row,
            local.index(),
            &self.pool.routes,
            &self.pool.flights,
            &mut self.pool.deadlines,
        );
        match oneshot::raw::Entry::try_new(access, local.parts().epoch()) {
            Ok(entry) => entry.retry(self.driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Ok(Progress::Idle)
            }
        }
    }
}
