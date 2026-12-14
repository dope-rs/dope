use std::{
    marker, mem,
    os::fd::{self, AsFd as _},
    ptr, slice, time,
};

use o3::mem::{Lease, quota};

use crate::{reactor::ready, table};
use dope_sys::{
    Errno,
    io::reactor::{
        self,
        ready::{Cause, Failure},
    },
    table::change::Filter,
};

use crate::{
    reactor::{CAPACITY, LANES},
    sealed::{Event, Queue},
    store::{change::Batch, table::Files},
};

type Storage = [mem::MaybeUninit<Event>; CAPACITY];

pub struct Poll<S, F> {
    kq: Queue,
    failure: Option<F>,
    cursor: u8,
    slots: marker::PhantomData<fn() -> S>,
}

impl<S, F> fd::AsFd for Poll<S, F> {
    fn as_fd(&self) -> fd::BorrowedFd<'_> {
        self.kq.as_fd()
    }
}

impl<S, F> Poll<S, F>
where
    S: table::Slots,
    F: Failure<Index = S::Index, Missing = S::Missing>,
{
    pub fn try_new() -> Result<Self, reactor::Create> {
        Ok(Self {
            kq: Queue::new()?,
            failure: None,
            cursor: 0,
            slots: marker::PhantomData,
        })
    }

    pub fn storage() -> Storage {
        [const { mem::MaybeUninit::uninit() }; CAPACITY]
    }

    pub(crate) fn next_lane(&mut self) -> usize {
        let cursor = self.cursor as usize;
        self.cursor = (self.cursor + 1) % LANES;
        cursor
    }

    /// The first retained failure leaves at most RECEIPTS - 1 additional receipts.
    pub fn revoke(&mut self, files: &mut Files<S>) -> Result<(), ready::Failures<F>> {
        self.check()?;
        while !files.changes().is_empty() {
            let mut tail = files.edit().tail(ready::RECEIPTS);
            self.receipts(tail.changes())?;
            tail.commit();
        }
        Ok(())
    }

    pub(crate) fn is_failed(&self) -> bool {
        self.failure.is_some()
    }

    pub fn check(&self) -> Result<(), F> {
        match self.failure {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    pub fn fail(&mut self, error: F) -> F {
        *self.failure.get_or_insert(error)
    }

    pub fn wait<'a, Tag>(
        &mut self,
        files: &mut Files<S>,
        events: &'a mut Storage,
        limit: usize,
        timeout: Option<time::Duration>,
        changes: &mut Lease<quota::Return<'_, Tag, usize>>,
    ) -> Result<slice::Iter<'a, Event>, F> {
        use crate::table::change::Batch as _;
        use libc::time_t;

        self.check()?;
        let timeout = timeout
            .map(|span| {
                if span.as_secs() > time_t::MAX as u64 {
                    return Err(F::from(Cause::Timeout(span)));
                }
                Ok(libc::timespec {
                    tv_sec: span.as_secs() as time_t,
                    tv_nsec: span.subsec_nanos().into(),
                })
            })
            .transpose()?;
        let mut batch = files.edit().batch(changes);
        let (deletes, updates) = batch.split();
        if !deletes.as_slice().is_empty()
            && let Err(failures) = self.receipts(deletes)
        {
            return Err(failures.first);
        }
        let empty = updates.as_slice().is_empty();
        if empty && limit == 0 {
            batch.commit();
            return Ok([].iter());
        }
        let ready = match Queue::wait(self.kq.as_fd(), &updates, events, limit, timeout.as_ref()) {
            Ok(ready) => {
                batch.commit();
                ready
            }
            Err(errno) => {
                if errno.is_intr() && updates.as_slice().len() <= limit.min(CAPACITY) {
                    batch.commit();
                    &[]
                } else {
                    return Err(self.fail(F::from(Cause::Wait(errno))));
                }
            }
        };
        Ok(ready.iter())
    }

    /// EV_CLEAR consumes readiness once, preventing repeated shutdown completions.
    pub fn arm_shutdown(&self, fd: impl fd::AsRawFd, data: S::Data) -> Result<(), Errno> {
        let event = libc::kevent {
            ident: fd.as_raw_fd() as libc::uintptr_t,
            filter: libc::EVFILT_READ,
            flags: libc::EV_ADD | libc::EV_CLEAR,
            fflags: 0,
            data: 0,
            udata: ptr::without_provenance_mut(data.into()),
        };
        self.kq.submit(&[event])
    }
    /// Each bounded change owns one receipt slot, so no application readiness
    /// can be consumed. Only an absent deletion is an already completed change.
    fn receipts(&mut self, changes: Batch<'_, S>) -> Result<(), ready::Failures<F>> {
        use crate::table::change::Batch as _;
        use ready::{Failures, RECEIPTS};

        let mut receipts = [const { mem::MaybeUninit::uninit() }; RECEIPTS];
        for batch in changes.receipts() {
            let staged = batch.as_slice();
            loop {
                let received =
                    match Queue::wait(self.kq.as_fd(), &batch, &mut receipts, staged.len(), None) {
                        Ok(received) => received,
                        Err(errno) if errno.is_intr() => continue,
                        Err(errno) => {
                            return Err(self.fail(F::from(Cause::Changes(errno))).into());
                        }
                    };
                let mut failures = received.iter().zip(staged).filter_map(|(receipt, change)| {
                    let errno = match receipt.error() {
                        None => return None,
                        Some(errno)
                            if change.flags & libc::EV_DELETE != 0
                                && errno.code().get() == libc::ENOENT =>
                        {
                            return None;
                        }
                        Some(errno) => errno,
                    };
                    let filter = if change.filter == libc::EVFILT_READ {
                        Filter::Read
                    } else {
                        Filter::Write
                    };
                    Some(F::revoke(receipt.ident(), filter, errno))
                });
                let Some(first) = failures.next() else {
                    break;
                };
                let mut rest = [const { None }; RECEIPTS - 1];
                for (slot, failure) in rest.iter_mut().zip(failures) {
                    *slot = Some(failure);
                }
                return Err(Failures {
                    first: self.fail(first),
                    rest,
                });
            }
        }
        Ok(())
    }
}
