use std::ptr;

use dope_core::driver::{
    result,
    route::{Identity, KeyTag, lease},
    storage,
    schedule::clock::timer,
};
use crate::network::connection::pool;
use crate::client::open as opening;
use o3::{base::cell::region, depot::capacity};

use crate::app::creation;
use crate::client::attempt::{
    self, mode,
    queue::{self, storage::Linked},
};

pub struct Control<'a, 'd, T: dope_net::Transport, ID: Identity = KeyTag<0>> {
    pub(in crate::client) source: &'a queue::Source<'d, T, ID>,
}

impl<'d, T: dope_net::Transport, ID: Identity> attempt::Contract<'d, ID>
    for Control<'_, 'd, T, ID>
{
    fn claim(
        &self,
        _: &mut storage::Context<'_, 'd>,
    ) -> Result<lease::Claim<'d, ID>, creation::Error>
    where
        ID: 'd,
    {
        self.source.route.take().ok_or(creation::Error::Config(
            crate::ConfigError::ConnectorRouteUnavailable,
        ))
    }

    fn identity(&self) -> Option<ptr::NonNull<()>> {
        Some(ptr::NonNull::from(&self.source.table).cast())
    }

    fn is_runnable(&self, retry: &timer::Alarm<'d>) -> bool {
        let table = &self.source.table;
        table.heads[1].first().is_some()
            || (table.deferred.get().is_none() && table.heads[0].first().is_some() && !retry.is_armed())
    }
}

impl<'a, 'd, T: dope_net::Transport, ID: Identity> Control<'a, 'd, T, ID> {
    pub(in crate::client) fn take(&mut self) -> Option<(attempt::Id<'d, ID>, pool::Key<'d, ID>)> {
        Some(Linked::<_, _, 1>::front(&self.source.table)?.cancel())
    }

    pub(in crate::client) fn poll(
        &mut self,
    ) -> Option<(attempt::Id<'d, ID>, attempt::StreamTarget<T>)> {
        let table = &self.source.table;
        let slot = Linked::front(table)?;
        let key = slot.key();
        table.clear(key);
        Some((key, slot.open()))
    }

    pub(in crate::client) fn defer(
        &mut self,
        key: attempt::Id<'d, ID>,
        plan: attempt::StreamTarget<T>,
    ) -> Result<(), queue::Lookup<'d, ID>> {
        let table = &self.source.table;
        table.try_slot(key)?.defer(plan, &table.deferred);
        Ok(())
    }

    pub(in crate::client) fn reject(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Result<(), queue::Lookup<'d, ID>> {
        self.source.table.try_slot(key)?.reject();
        Ok(())
    }

    pub(in crate::client) fn disconnect(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Result<(), queue::Lookup<'d, ID>> {
        let table = &self.source.table;
        table.try_slot(key)?.free();
        table.clear(key);
        Ok(())
    }

    pub(in crate::client) fn bind(
        &mut self,
        key: attempt::Id<'d, ID>,
        local: pool::Key<'d, ID>,
    ) -> Result<(), queue::Lookup<'d, ID>> {
        self.source.table.try_slot(key)?.bind(local);
        Ok(())
    }

    pub(in crate::client) fn failed(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Result<attempt::Transition, queue::Lookup<'d, ID>> {
        Ok(self.source.table.try_slot(key)?.fail())
    }

    pub(in crate::client) fn close(
        &mut self,
        key: attempt::Id<'d, ID>,
    ) -> Result<Option<attempt::Completion<'a, 'd, ID>>, queue::Lookup<'d, ID>> {
        let table = &self.source.table;
        Ok(match table.try_slot(key)?.close() {
            attempt::Transition::Applied => Some(attempt::Completion::queued(key, table)),
            attempt::Transition::Stale => None,
        })
    }
}

impl<'d, T: dope_net::Transport, ID: Identity> attempt::Control<'d, T, ID>
    for Control<'_, 'd, T, ID>
{
    type Mode = mode::Local;
    type Install = crate::app::dispatch::raw::Omit;
    type Error = queue::Lookup<'d, ID>;

    fn capacity(&self) -> capacity::Count {
        capacity::Count::new(self.source.table.nodes.capacity() as u32)
    }

    fn is_pending(&self) -> bool {
        self.source.table.heads[0].first().is_some()
    }

    fn rejected(
        &mut self,
        _: attempt::Id<'d, ID>,
        error: result::SubmitError,
    ) -> result::SubmitError {
        error
    }

    fn kill(
        &mut self,
        key: attempt::Id<'d, ID>,
        _: Option<opening::Exhaustion>,
    ) -> Result<(), Self::Error> {
        self.disconnect(key)
    }
}

impl<'d, T: dope_net::Transport, ID: Identity> attempt::Connected<'d, T, ID>
    for Control<'_, 'd, T, ID>
{
    fn connected(
        &mut self,
        key: attempt::Id<'d, ID>,
        _: &region::Token<region::Identity<'d, 1>>,
    ) -> Result<attempt::Connection, Self::Error> {
        Ok(match self.source.table.try_slot(key)?.connected() {
            attempt::Transition::Applied => attempt::Connection::Applied(()),
            attempt::Transition::Stale => attempt::Connection::Stale,
        })
    }
}
