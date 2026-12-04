use crate::network::conn::oneshot::{self, Error, Pool, Progress, routes};
use dope_core::{
    Errno,
    dope_sys::io::reactor::event::{self, Connect, Report, kind},
    driver::{
        life, result,
        retained::flight,
        route::{self, Identity},
    },
    io::{
        event::{Member, net::socket::Failure},
        fd::handles,
        socket::{self, pending},
        transfer,
    },
};
use dope_net::link::egress::data;
use o3::{
    depot::{self, arena::slab::external::errors, heap},
    mem::slot,
};
use std::{mem::MaybeUninit, ptr};

type Completion<'event, 'd, C, O, K> =
    Member<'event, 'd, event::Entry<flight::Complete<'d>, C, O>, K>;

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
    R: Report<Event = crate::Reported>,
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

    pub fn socket(
        &mut self,
        done: slot::Occupied<
            '_,
            event::Entry<
                flight::Complete<'d>,
                kind::Socket,
                Result<handles::CreatedSlot<'d>, Failure>,
            >,
        >,
    ) -> Progress<A> {
        let Some(mut entry) = oneshot::raw::Entry::for_event(self.pool, done.token()) else {
            drop(done);
            return Progress::Idle;
        };
        let driver = &mut *self.driver;
        let cell = entry.current.get_mut();
        let phase = &raw mut cell.phase.kind;
        if !matches!(cell.phase.kind, oneshot::raw::Phase::Creating) {
            return Progress::Idle;
        }
        // SAFETY: Creating retains the original native field and unchanged Config.
        let socket = unsafe { &mut *cell.phase.native.creating };
        let options = unsafe { &cell.phase.detail.connect.options };
        let (token, outcome) = event::Entry::<_, _, Result<_, _>>::consume(done);
        let socket = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::from_mut(socket).cast::<MaybeUninit<handles::Creation<'d>>>(),
            )
            .assume_init()
        };
        let fd = match outcome {
            Ok(made) => match handles::CreatedSlot::join(made, socket, token) {
                Ok(fd) => fd,
                Err(socket) => {
                    drop(socket.into_uninit());
                    return Progress::Idle;
                }
            },
            Err(cause) => {
                if !socket.matches(token) {
                    drop(socket.into_uninit());
                    return Progress::Idle;
                }
                handles::Creation::detach(socket);
                let result = Err(match cause {
                    Failure::Create(error) => Error::Socket(error),
                    Failure::Retired => Error::Abandoned,
                });
                return match entry.take::<false>() {
                    Some(owner) => Progress::Complete {
                        authority: owner,
                        result,
                    },
                    None => Progress::Idle,
                };
            }
        };
        if cell.authority.is_none() {
            drop(fd.into_uninit());
            return entry.finish(Err(Error::Abandoned), driver);
        }
        // SAFETY: the exclusive Current retains both native payload and address.
        let result = unsafe {
            oneshot::raw::Entry::<ID, A, P, B>::dial(
                phase,
                fd,
                options,
                &cell.address,
                entry.local.physical(),
                entry.flights,
                driver.context(),
            )
        };
        entry.dialled(result, driver).unwrap_or(Progress::Pending)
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
        let phase = &raw mut cell.phase.kind;
        if !matches!(cell.phase.kind, oneshot::raw::Phase::Connecting) {
            return Err(done);
        }
        // SAFETY: the selected phase owns Connection and the original Config.
        let pending = unsafe { &mut *cell.phase.native.connecting };
        let window = unsafe { cell.phase.detail.connect.send_window };
        // SAFETY: Current owns this exact initialized native field.
        let pending = unsafe {
            slot::raw::Vacant::new(
                &mut *ptr::from_mut(pending)
                    .cast::<MaybeUninit<pending::raw::Owner<'d, kind::Connect, ()>>>(),
            )
            .assume_init()
        };
        let (fd, outcome) = match pending::raw::Owner::complete(pending, done.get()) {
            Ok(done) => done,
            Err(pending) => {
                drop(pending.into_uninit());
                return Err(done);
            }
        };
        if let Err(error) = outcome {
            drop(fd.into_uninit());
            return Ok(entry.finish(Err(error.into()), driver));
        }
        if cell.authority.is_none() {
            drop(fd.into_uninit());
            return Ok(entry.finish(Err(Error::Abandoned), driver));
        }
        let until = match now.try_add(window) {
            Ok(until) => until,
            Err(error) => {
                drop(fd.into_uninit());
                return Ok(entry.finish(Err(Error::SendDeadlineOverflow(error)), driver));
            }
        };
        let sent = oneshot::raw::Entry::<ID, A, P, B>::transmit(
            &cell.payload,
            cell.offset,
            &fd,
            entry.local.physical(),
            entry.flights,
            driver.context(),
        );
        drop(fd.into_uninit());
        unsafe { phase.write(oneshot::raw::Phase::SendRetry) };
        let epoch = entry.local.parts().epoch();
        // SAFETY: authority is still present, so this Current retains its original
        // connect deadline. Cancellation or expiry removes it before taking authority.
        let position = unsafe { entry.deadlines.position(entry.local.index()) };
        unsafe {
            heap::raw::Source::replace::<true>(
                entry.deadlines,
                position as usize,
                (entry.local.index(), routes::Due::Send { epoch, at: until }),
            );
        }
        Ok(entry.submitted(sent, driver).unwrap_or(Progress::Pending))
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
        let phase = &raw mut cell.phase.kind;
        if !matches!(cell.phase.kind, oneshot::raw::Phase::Sending) {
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
            phase.write(oneshot::raw::Phase::SendRetry);
        }
        let bytes = match done.get().outcome() {
            Ok(bytes) => bytes,
            Err(error) => {
                return Ok(entry.finish(Err(Error::Send(error)), driver));
            }
        };
        if bytes.is_zero() || bytes > transfer::Len::from_nonzero(bound) {
            return Ok(entry.finish(
                Err(Error::SendAmount {
                    observed: bytes,
                    submitted: bound,
                }),
                driver,
            ));
        }
        cell.offset += bytes.into_raw();
        if cell.authority.is_none() {
            return Ok(entry.finish(Err(Error::Abandoned), driver));
        }
        // SAFETY: the same native prefix is initialized and retained by Current.
        let sent = oneshot::raw::Entry::<ID, A, P, B>::transmit(
            &cell.payload,
            cell.offset,
            fd,
            entry.local.physical(),
            entry.flights,
            driver.context(),
        );
        Ok(entry.submitted(sent, driver).unwrap_or(Progress::Pending))
    }

    /// Retries one operation; a full submission queue retains it for a later turn.
    pub fn retry_one(&mut self) -> Result<Progress<A>, result::SubmitError> {
        let Some(local) = self.pool.retries.pop_front() else {
            return Ok(Progress::Idle);
        };
        // SAFETY: this exact Pool's retry queue retained the admitted position.
        let access = oneshot::raw::Access::new(unsafe {
            depot::raw::Proof::new((&mut *self.pool, local.index()))
        });
        match oneshot::raw::Entry::try_new(access, local.parts().epoch()) {
            Ok(entry) => entry.retry(self.driver),
            Err(errors::Lookup::Physical { .. } | errors::Lookup::Generation { .. }) => {
                Ok(Progress::Idle)
            }
        }
    }
}
