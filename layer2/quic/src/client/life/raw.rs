use crate::client::life::{
    Capacity, Table,
    endpoint::{Endpoint, Phase},
};
use crate::client::{self, build};
use o3::{
    alloc::{self, BoxSliceExt as _},
    depot::{self, heap, queue::links},
};
use std::{mem::MaybeUninit, ptr::NonNull, time};

pub(super) fn allocate<'d, const DOMAIN: u8>(
    capacity: Capacity,
    now: time::Instant,
) -> Result<Table<'d, DOMAIN>, build::Error> {
    let extent = heap::raw::Capacity::try_new(capacity).map_err(build::Error::Storage)?;
    let mut memory = alloc::raw::Uninit::try_new(extent).map_err(|error| {
        build::Error::Storage(heap::Error::Allocation {
            capacity,
            layout: alloc::raw::Shape::layout(&extent),
            error,
        })
    })?;
    let (entries, slots, rows, _) = memory.planes_mut();
    for (offset, ((entry, position), row)) in entries
        .iter_mut()
        .zip(slots.iter_mut())
        .zip(rows.iter_mut())
        .enumerate()
    {
        // SAFETY: The admitted capacity excludes the sentinel from every issued index.
        let index = unsafe { <links::Index as depot::raw::Word>::from_offset(offset) };
        entry.write((index, now));
        position.write(offset as u32);
        row.write(Endpoint {
            attempt: client::AttemptState::initial(),
            reconnect: None,
            hook: links::Hook::new(index),
            phase: Phase::Scheduled,
            payload: MaybeUninit::uninit(),
        });
    }
    let rows = NonNull::from(rows).cast::<Endpoint<'d, DOMAIN>>();
    // SAFETY: Every root, reverse position and auxiliary row was initialized in this allocation.
    let rows = unsafe { memory.finish(capacity.get() as u32, rows) };
    let reverse = Box::try_repeat(capacity.get(), None).map_err(build::Error::Reverse)?;
    Ok(Table { rows, reverse })
}

/// # Safety
/// Every member of this FIFO belongs to this table's resident hook plane.
pub(super) unsafe fn pop<'a, 'd, const DOMAIN: u8>(
    table: &'a mut Table<'d, DOMAIN>,
    queue: &links::raw::Chain,
) -> Option<(links::Index, &'a mut Endpoint<'d, DOMAIN>)> {
    let index = queue.first()?;
    // SAFETY: front membership proves the link and its initialized resident together.
    unsafe { depot::raw::Hooks::chain_pop(table, queue, index) };
    Some((index, unsafe { table.rows.resident_mut(index) }))
}

unsafe impl<const DOMAIN: u8> depot::raw::Hooks for Table<'_, DOMAIN> {
    unsafe fn hook_raw(&self, index: links::Index) -> &links::Hook {
        &unsafe { self.rows.resident(index) }.hook
    }
}
