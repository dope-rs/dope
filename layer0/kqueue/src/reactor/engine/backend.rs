use crate::{
    Backend,
    reactor::{Engine, Key, Slot, Slots},
    sockets::Handle,
};
use dope_sys::{
    engine::admit,
    io::{
        reactor::{
            complete::{self, Queue as _},
            read,
            ready::{
                self, Poll as _,
                store::{self, Create, State as _, submit},
            },
            retry::{self, State as _},
        },
        request,
    },
    memory::buffer::Pool,
    table::{
        self, Files as _,
        change::{self, Changes as _, Delete as _},
        closed,
        registry::{self, State as _},
    },
};
use o3::depot::map::Plan;
use std::ops::ControlFlow;

impl<C: ready::Driver> ready::Backend<C> for Engine<C> {
    type Failure = <<C::Context as store::Context>::Poll as ready::Poll<
        <C::Context as store::Context>::Slots,
    >>::Failure;
    type Slot = Slot<C>;
    type Closed =
        closed::Completed<Self::Slot, <Slots<C> as table::raw::Slots>::Missing, Self::Failure>;
    fn try_new(
        recv: <<C::Context as store::Context>::Pool as Pool>::Layout,
        slots: <<C::Context as store::Context>::Slots as table::raw::Slots>::Layout,
        plan: Plan,
        capacity: <C::Queue as complete::Queue>::Capacity,
    ) -> Result<
        (
            Self,
            <<C::Context as store::Context>::Pool as Pool>::Context,
        ),
        Create,
    > {
        let (recv, context) = <<C::Context as store::Context>::Pool as Pool>::try_new(recv)
            .map_err(Create::Buffer)?;
        let reads = <<C::Context as store::Context>::Reads as registry::State<
            Slots<C>,
            <C::Context as store::Context>::Read,
        >>::try_new(plan)
        .map_err(Create::Allocation)?;
        let retries = <<C::Context as store::Context>::Writes as retry::State<
            <C::Context as store::Context>::Pending,
        >>::try_new(plan)
        .map_err(Create::Allocation)?;
        let pending = C::Queue::try_new(capacity).map_err(Create::Queue)?;
        let files =
            <<C::Context as store::Context>::Files as table::Files<Slots<C>>>::try_new(slots)
                .map_err(Create::Allocation)?;
        let poll = <<C::Context as store::Context>::Poll as ready::Poll<Slots<C>>>::try_new()
            .map_err(Create::Reactor)?;
        Ok((
            Self {
                state: C::State::new(retries, files, poll, reads, recv),
                pending,
            },
            context,
        ))
    }

    fn state(&self) -> &C::State {
        &self.state
    }

    fn state_mut(&mut self) -> &mut C::State {
        &mut self.state
    }

    fn cursor(&mut self) -> usize {
        self.state.edit().poll.next_lane()
    }

    fn change_len(&self) -> usize {
        self.state.view().files.changes().len()
    }

    fn available(&self) -> usize {
        self.pending.available()
    }

    fn has_changes(&self) -> bool {
        !self.state.view().files.changes().is_empty()
    }

    fn has_pending(&self) -> bool {
        !self.pending.is_empty()
    }

    fn can_resume(&self) -> bool {
        self.state.view().reads.can_resume()
    }

    fn check(&self) -> Result<(), Self::Failure> {
        self.state.view().poll.check()
    }

    fn quiesce<'a>(&'a mut self) -> Result<(), ready::Failures<Self::Failure>>
    where
        C::Context: 'a,
    {
        self.check()?;
        let parts = self.state.edit();
        if let ControlFlow::Break(()) = parts.poll.execute(
            || {
                let reads = parts.reads.files().map(|id| (id, change::Filter::Read));
                let writes = parts.retries.files().map(|id| (id, change::Filter::Write));
                parts.files.try_delete(reads.chain(writes))?.commit();
                Ok::<(), change::Index<_>>(())
            },
            Self::Failure::from,
        ) {
            return parts.poll.check().map_err(ready::Failures::from);
        }
        parts.poll.revoke(parts.files)?;
        parts.reads.clear();
        parts.retries.clear();
        Ok(())
    }

    fn close<'a>(&'a mut self, slot: Self::Slot) -> Self::Closed
    where
        C::Context: 'a,
    {
        if let Some(raw) = self.state.view().files.raw(slot) {
            let parts = self.state.edit();
            if let ControlFlow::Continue(Some(target)) = parts.poll.execute(
                || parts.reads.remove_fd(raw, parts.files),
                Self::Failure::from,
            ) {
                self.pending.suppress(target);
            }
            if !self.state.view().poll.is_failed()
                && let ControlFlow::Continue(Some(target)) =
                    retry::raw::Write::take_fd(&mut self.state.write(), raw)
            {
                self.pending.suppress(target);
            }
        }
        let file = self.state.edit().files.close(slot);
        closed::Completed {
            slot,
            file,
            reactor: self.check(),
        }
    }
}

impl<C> admit::Backend<C> for Engine<C>
where
    C: submit::Context<Handle = Handle> + admit::Context<Native = Backend, Key = Key<C>>,
    C::Inputs: request::Context<Target = Slot<C>, Outbound = C::Outbound>,
    C::Failure: From<<Self as ready::Backend<C>>::Failure>,
{
    fn try_cancel<const FAMILY: u8>(
        &mut self,
        key: C::Key,
        pending: bool,
        _slot: Option<&<C::Inputs as request::Context>::Target>,
    ) -> Result<admit::Cancelled, admit::Error<(C::Key, admit::Cause<C::Failure>)>> {
        const { assert!(FAMILY < 4) };
        if self.pending.is_terminal(key) {
            return Ok(admit::Cancelled::Queued);
        }
        if !pending {
            return Ok(admit::Cancelled::Completed);
        }
        let result = if FAMILY == 3 {
            Err(admit::Error::Rejected(admit::Cause::Absent(admit::Absent)))
        } else if FAMILY == 2 {
            retry::raw::Write::try_cancel::<C::Failure>(self.state.write(), key, &mut self.pending)
        } else {
            let family = if FAMILY == 0 {
                read::Family::Accept
            } else {
                read::Family::Recv
            };
            read::Arm::try_cancel::<C::Failure>(self.state.read(), key, family, &mut self.pending)
        };
        match result {
            Ok(()) => Ok(admit::Cancelled::Submitted),
            Err(admit::Error::Full(full)) => Err(admit::Error::Full(full)),
            Err(admit::Error::Rejected(cause)) => Err(admit::Error::Rejected((key, cause))),
        }
    }
}
