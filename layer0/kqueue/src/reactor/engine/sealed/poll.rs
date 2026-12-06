use crate::reactor::{CAPACITY, Engine, Slots, engine::sealed};
use dope_sys::{
    engine::{self, register::Interest},
    io::reactor::{
        complete::{Queue as _, Vacancy as _},
        read,
        ready::{
            self, Backend as _, Poll as _,
            delivery::{Decoded, Event as _},
            store::{self, State as _},
        },
        retry,
    },
    table::registry::{Query, State as _},
};
use o3::mem;
use std::time::{self, Duration};

pub(in crate::reactor::engine) struct Poll {
    cursor: usize,
    pub(in crate::reactor::engine) resume: bool,
    kernel: bool,
}

impl Poll {
    pub(in crate::reactor::engine) fn new(cursor: usize) -> Self {
        Self {
            cursor,
            resume: true,
            kernel: true,
        }
    }

    pub(in crate::reactor::engine) fn completions<C, D, A, R, Tag>(
        &mut self,
        loan: &mut sealed::Delivery<'_, '_, C, D, A, R>,
        quota: &mem::raw::Shared<'_, Tag>,
        step: &mut usize,
        before: &mut usize,
    ) -> Result<bool, <Engine<C> as ready::Backend<C>>::Failure>
    where
        C: ready::Driver<Context: ready::raw::Decode>,
    {
        let engine = &mut *loan.engine;
        while *step < 4 && quota.remaining() != 0 {
            let lane = self.cursor.wrapping_add(*step) % 4;
            *step += 1;
            let (edits, done) = match lane {
                0 => {
                    if self.resume {
                        let mut budget = quota.lease_up_to::<Tag>(quota.remaining());
                        loop {
                            engine.check()?;
                            let blocked = {
                                let Some(vacant) = engine.pending.vacant() else {
                                    break;
                                };
                                let Some(take) = budget.take() else { break };
                                let Some(item) = engine.state.edit().reads.pop_resume() else {
                                    break;
                                };
                                take.commit();
                                match engine.state.poll(Query::Exact(item)) {
                                    // SAFETY: this loan retains the registered operation and its pool.
                                    Some(poll) => {
                                        unsafe { read::raw::Poll::resume(poll, vacant) }.is_break()
                                    }
                                    None => false,
                                }
                            };
                            if blocked {
                                engine.check()?;
                                self.resume = false;
                                *before = before.saturating_sub(1);
                                break;
                            }
                        }
                    }
                    continue;
                }
                1 => {
                    let left = quota.remaining();
                    let done = if *step < 4 {
                        *step += 1;
                        left
                    } else {
                        0
                    };
                    if !self.kernel && !engine.has_changes() {
                        continue;
                    }
                    (left, done)
                }
                2 if self.kernel => (0, quota.remaining()),
                2 => continue,
                _ => return Ok(true),
            };
            // SAFETY: the same owner retains all registered inputs throughout this batch.
            self.kernel = unsafe { service(engine, quota, Some(Duration::ZERO), edits, done) }?;
        }
        Ok(false)
    }
    pub(in crate::reactor::engine) fn flush<C, D, A, R, Tag>(
        loan: &mut sealed::Delivery<'_, '_, C, D, A, R>,
        quota: &mem::raw::Shared<'_, Tag>,
    ) -> Result<bool, <Engine<C> as ready::Backend<C>>::Failure>
    where
        C: ready::Driver<Context: ready::raw::Decode>,
    {
        let engine = &mut *loan.engine;
        let left = quota.remaining();
        if engine.has_changes() && left != 0 {
            // SAFETY: this loan retains all registered inputs through native completion.
            unsafe { service(engine, quota, Some(Duration::ZERO), left, 0) }?;
        }
        engine.check()?;
        Ok(engine.has_changes())
    }
}

/// # Safety
/// Registered storage and kernel identities remain live for this driver's flights.
unsafe fn service<C: ready::Driver<Context: ready::raw::Decode>, Tag>(
    engine: &mut Engine<C>,
    quota: &mem::raw::Shared<'_, Tag>,
    timeout: Option<Duration>,
    changes: usize,
    done: usize,
) -> Result<bool, <Engine<C> as ready::Backend<C>>::Failure> {
    engine.check()?;
    let queued = engine.change_len();
    let mut edits = quota.lease_up_to::<Tag>(changes.min(queued));
    let cap = done
        .min(quota.remaining())
        .min(engine.available())
        .min(CAPACITY);
    let mut done = quota.lease_up_to::<Tag>(cap);
    if cap == 0 && edits.remaining() == 0 {
        return Ok(true);
    }
    let timeout = if cap == 0 || queued > edits.remaining() {
        Some(Duration::ZERO)
    } else {
        timeout
    };
    let mut storage = <<C::Context as store::Context>::Poll as ready::Poll<Slots<C>>>::storage();
    let parts = engine.state.edit();
    let events = parts
        .poll
        .wait(parts.files, &mut storage, cap, timeout, &mut edits)?;
    for event in events {
        {
            let Some(vacant) = engine.pending.vacant() else {
                break;
            };
            let Some(take) = done.take() else { break };
            take.commit();
            let filter = event.filter();
            let error = event.error();
            let eof = event.is_eof();
            // SAFETY: this record is from the kernel queue paired with the registered owner.
            let data = unsafe { <C::Context as ready::raw::Decode>::decode(event.data()) };
            match data {
                Decoded::Public(key) if filter == libc::EVFILT_WRITE => {
                    // SAFETY: this owner retains the submitted write through completion.
                    unsafe {
                        retry::raw::Write::dispatch(&mut engine.state.write(), key, error, vacant)
                    };
                }
                Decoded::Public(key) => {
                    if let Some(poll) = engine.state.poll(Query::Echo(key)) {
                        // SAFETY: the resolved read retains its original storage and layout.
                        unsafe { read::raw::Poll::dispatch(poll, filter, error, vacant) };
                    }
                }
                Decoded::Shutdown(interest)
                    if filter != libc::EVFILT_WRITE
                        && (matches!(interest, Interest::Readable) || eof || error.is_some()) =>
                {
                    vacant.push(<C::Context as ready::raw::Decode>::SHUTDOWN);
                }
                Decoded::Shutdown(_) | Decoded::Empty => {}
            }
        }
        engine.check()?;
    }
    Ok(cap == 0 || done.remaining() == 0)
}

impl<C: ready::Driver<Context: ready::raw::Decode>> engine::raw::Poll for Engine<C>
where
    <Self as ready::Backend<C>>::Failure: Copy + Eq,
{
    type Context = C::Context;
    type Error = <Self as ready::Backend<C>>::Failure;

    unsafe fn wait<'a, Tag>(
        &'a mut self,
        quota: mem::raw::Shared<'_, Tag>,
        timeout: Option<time::Duration>,
        busy: bool,
    ) -> Result<(), Self::Error>
    where
        C::Context: 'a,
    {
        let left = quota.remaining();
        if left == 0 {
            return self.check();
        }
        let cursor = self.cursor();
        let span = if self.has_pending() || busy || self.can_resume() {
            Some(Duration::ZERO)
        } else {
            timeout
        };
        if cursor == 2 {
            let span = if self.has_changes() {
                Some(Duration::ZERO)
            } else {
                span
            };
            // SAFETY: both batches borrow the caller's live registration.
            unsafe { service(self, &quota, span, 0, left) }?;
            unsafe { service(self, &quota, Some(Duration::ZERO), quota.remaining(), 0) }?;
        } else {
            // SAFETY: the host retains this registration until the native turn returns.
            unsafe { service(self, &quota, span, left, left) }?;
        }
        Ok(())
    }
}
