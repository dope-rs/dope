use std::ops::ControlFlow;

use dope_sys::{
    io::reactor::{
        complete::Queue as _,
        ready::{Backend as _, Poll as _, store::State as _},
    },
    table::registry::{Query, State as _},
};
use o3::mem::quota;

use crate::reactor::{
    Engine,
    engine::{Budget, Context, engine, read, ready, state, task, time},
    turn::raw::poll,
};

impl<C: ready::Driver> ready::raw::Poll<C> for Engine<C>
where
    C::Context: ready::raw::Decode,
{
    unsafe fn resume<'a>(
        &'a mut self,
        budget: &mut impl Budget,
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
                let Some(item) = self.state.edit().reads.pop_resume() else { break };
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

    unsafe fn wait<'a>(
        &'a mut self,
        timeout: Option<time::Duration>,
        changes: &mut impl Budget,
        done: &mut impl Budget,
    ) -> Result<(), Self::Failure>
    where
        C::Context: 'a,
    {
        self.check()?;
        let mut events = <C::Context as Context>::Poll::storage();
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

    unsafe fn commit<'a, Tag>(
        &'a mut self,
        quota: quota::Shared<'_, Tag>,
        deferred: impl FnOnce() -> bool,
    ) -> Result<task::Poll<()>, Self::Error>
    where
        C::Context: 'a,
    {
        if self.has_changes() && quota.remaining() != 0 {
            unsafe {
                poll(
                    self,
                    &quota,
                    Some(time::Duration::ZERO),
                    quota.remaining(),
                    0,
                )
            }?;
        }
        self.check()?;
        let changes = self.has_changes();
        drop(quota);
        let pending = deferred();
        Ok(if changes || pending {
            task::Poll::Pending
        } else {
            task::Poll::Ready(())
        })
    }

    unsafe fn wait<'a, Tag>(
        &'a mut self,
        quota: quota::Shared<'_, Tag>,
        timeout: Option<time::Duration>,
        busy: bool,
    ) -> Result<(), Self::Error>
    where
        C::Context: 'a,
    {
        let remaining = quota.remaining();
        if remaining == 0 {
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
            unsafe { poll(self, &quota, span, 0, remaining) }?;
            unsafe {
                poll(
                    self,
                    &quota,
                    Some(time::Duration::ZERO),
                    quota.remaining(),
                    0,
                )
            }?;
        } else {
            unsafe { poll(self, &quota, span, remaining, remaining) }?;
        }
        Ok(())
    }
}
