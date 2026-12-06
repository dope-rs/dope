use crate::{
    client::{self, protocol},
    conn::id,
    errors,
    runtime::mux,
};
use o3::{
    alloc,
    depot::{capacity, heap, queue::links},
};
use std::{ptr::NonNull, time};

pub(in crate::client) enum Admission {
    Open,
    Sealed,
    Failed(protocol::Failure),
}

type Rows<T> = alloc::raw::Block<
    heap::raw::Capacity<
        (links::Index, time::Instant),
        u32,
        T,
        capacity::Limit<{ mux::MAX_CONNECTIONS }>,
    >,
    u32,
    NonNull<T>,
>;

pub struct Table<'d, const DOMAIN: u8> {
    pub(in crate::client) rows: Rows<client::raw::Endpoint<'d, DOMAIN>>,
    pub(in crate::client) admission: Admission,
}

impl<'d, const DOMAIN: u8> Table<'d, DOMAIN> {
    pub(in crate::client) fn handle(
        &self,
        slot: client::SlotId,
    ) -> Option<id::Handle<id::Driver<'d>, DOMAIN>> {
        self.rows.values().get(slot.index() as usize)?.handle()
    }

    pub(in crate::client) fn handles(
        &self,
    ) -> impl Iterator<Item = id::Handle<id::Driver<'d>, DOMAIN>> + '_ {
        self.rows.values().iter().filter_map(|row| row.handle())
    }

    pub fn resolve(
        &self,
        domain: id::Domain,
        attempt: client::AttemptId,
    ) -> Result<id::Handle<id::Driver<'d>, DOMAIN>, errors::Access> {
        if attempt.domain != domain {
            return Err(errors::Access::InvalidHandle);
        }
        let row = self
            .rows
            .values()
            .get(attempt.slot.index() as usize)
            .ok_or(errors::Access::Closed)?;
        let handle = row.handle().ok_or(errors::Access::Closed)?;
        if row.attempt.generation() != attempt.generation {
            return Err(errors::Access::InvalidHandle);
        }
        Ok(handle)
    }

    pub(in crate::client) fn failure(&self) -> Option<protocol::Failure> {
        match self.admission {
            Admission::Failed(error) => Some(error),
            _ => None,
        }
    }
}
