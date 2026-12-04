use crate::reactor::{CAPACITY, Engine, Slots, state};
use dope_sys::{
    engine::{self, Mode},
    io::reactor::{
        complete::Queue as _,
        read,
        ready::{
            self, Backend as _, Poll as _,
            store::{self, State as _},
        },
    },
    table::{
        registry::{Query, State as _},
        token::host,
    },
};
use o3::mem::{self, quota};
use std::{ops::ControlFlow, time};

pub(super) struct Poll {
    cursor: usize,
    pub(super) resume: bool,
    kernel: bool,
}

impl Poll {
    pub(super) fn new(cursor: usize) -> Self {
        Self {
            cursor,
            resume: true,
            kernel: true,
        }
    }

    pub(super) fn completions<'d, Q, O, C, D, A, M, Tag>(
        &mut self,
        mode: &mut M,
        quota: &mem::raw::Shared<'_, Tag>,
        step: &mut usize,
        before: &mut usize,
    ) -> Result<bool, <Engine<C> as ready::Backend<C>>::Failure>
    where
        C: ready::Driver<Context: ready::raw::Decode + 'd>,
        D: host::raw::Drain + 'd,
        M: Mode<'d, Q, O> + engine::raw::Owner<'d, Engine<C>, D, A>,
    {
        while *step < 4 && quota.remaining() != 0 {
            let lane = self.cursor.wrapping_add(*step) % 4;
            *step += 1;
            if lane == 0 {
                if self.resume {
                    let mut budget = quota.lease_up_to::<M::Event>(quota.remaining());
                    let (backend, _, _, _, _, _) = unsafe { mode.parts() };
                    self.resume =
                        unsafe { ready::raw::Poll::resume(backend, &mut budget) }?.is_continue();
                    if !self.resume {
                        *before = before.saturating_sub(1);
                    }
                }
                continue;
            }
            if lane == 1 {
                let left = quota.remaining();
                let done = if *step < 4 {
                    *step += 1;
                    left
                } else {
                    0
                };
                let (backend, _, _, _, _, _) = unsafe { mode.parts() };
                if self.kernel || backend.has_changes() {
                    self.kernel = unsafe {
                        Self::service(backend, quota, Some(time::Duration::ZERO), left, done)
                    }?;
                }
                continue;
            }
            if lane == 2 {
                if self.kernel {
                    let (backend, _, _, _, _, _) = unsafe { mode.parts() };
                    self.kernel = unsafe {
                        Self::service(
                            backend,
                            quota,
                            Some(time::Duration::ZERO),
                            0,
                            quota.remaining(),
                        )
                    }?;
                }
                continue;
            }
            return Ok(true);
        }
        Ok(false)
    }

    /// # Safety
    /// Registered storage and kernel identities stay live for this driver's flights.
    pub(super) unsafe fn service<'a, C: ready::Driver<Context: ready::raw::Decode>, Tag>(
        engine: &'a mut Engine<C>,
        quota: &mem::raw::Shared<'_, Tag>,
        span: Option<time::Duration>,
        changes: usize,
        done: usize,
    ) -> Result<bool, <Engine<C> as ready::Backend<C>>::Failure>
    where
        C::Context: 'a,
    {
        let mut edits = quota.lease_up_to::<Tag>(changes.min(engine.change_len()));
        let cap = done
            .min(quota.remaining())
            .min(engine.available())
            .min(CAPACITY);
        let mut done = quota.lease_up_to::<Tag>(cap);
        unsafe { ready::raw::Poll::wait(engine, span, &mut edits, &mut done) }?;
        Ok(cap == 0 || done.remaining() == 0)
    }
}

impl<C: ready::Driver> ready::raw::Poll<C> for Engine<C>
where
    C::Context: ready::raw::Decode,
{
    unsafe fn resume<'a, Tag>(
        &'a mut self,
        budget: &mut quota::Lease<'_, Tag>,
    ) -> Result<ControlFlow<()>, Self::Failure>
    where
        C::Context: 'a,
    {
        loop {
            self.check()?;
            let blocked = {
                let Some(vacant) = self.pending.vacant() else {
                    break;
                };
                let Some(take) = budget.take() else { break };
                let Some(item) = self.state.edit().reads.pop_resume() else {
                    break;
                };
                take.commit();
                match self.state.poll(Query::Exact(item)) {
                    Some(poll) => unsafe { read::raw::Poll::resume(poll, vacant) }.is_break(),
                    None => false,
                }
            };
            if blocked {
                self.check()?;
                return Ok(ControlFlow::Break(()));
            }
        }
        Ok(ControlFlow::Continue(()))
    }

    unsafe fn wait<'a, Changes, Done>(
        &'a mut self,
        timeout: Option<time::Duration>,
        changes: &mut quota::Lease<'_, Changes>,
        done: &mut quota::Lease<'_, Done>,
    ) -> Result<(), Self::Failure>
    where
        C::Context: 'a,
    {
        self.check()?;
        let mut events = <<C::Context as store::Context>::Poll as ready::Poll<Slots<C>>>::storage();
        let cap = done.remaining();
        let limit = changes.remaining();
        let edits = limit != 0 && self.has_changes();
        if cap == 0 && !edits {
            return Ok(());
        }
        let timeout = if cap == 0 || self.change_len() > limit {
            Some(time::Duration::ZERO)
        } else {
            timeout
        };
        let ready = {
            let parts = self.state.edit();
            parts
                .poll
                .wait(parts.files, &mut events, cap, timeout, changes)?
        };
        for event in ready {
            let Some(vacant) = self.pending.vacant() else {
                break;
            };
            let Some(take) = done.take() else { break };
            take.commit();
            unsafe { state::dispatch::<C>(&mut self.state, vacant, event) };
            self.check()?;
        }
        Ok(())
    }
}

impl<C> engine::raw::Poll for Engine<C>
where
    C: ready::Driver<Context: ready::raw::Decode>,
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
            Some(time::Duration::ZERO)
        } else {
            timeout
        };
        if cursor == 2 {
            let span = if self.has_changes() {
                Some(time::Duration::ZERO)
            } else {
                span
            };
            unsafe { Poll::service(self, &quota, span, 0, left) }?;
            unsafe {
                Poll::service(
                    self,
                    &quota,
                    Some(time::Duration::ZERO),
                    quota.remaining(),
                    0,
                )
            }?;
        } else {
            unsafe { Poll::service(self, &quota, span, left, left) }?;
        }
        Ok(())
    }
}
