use std::{marker, num, ops};

use o3::{alloc, alloc::tail, base::marker::ThreadBound, depot::arena::linked::chain, mem};

use crate::{
    driver,
    driver::{
        receive::{
            credit,
            credit::{storage, storage::Entry},
        },
        route::table::conn,
        schedule::ready,
        settings,
    },
};

/// Owner of exact reusable linear retention groups.
pub struct Owner<T: Copy, S: Copy, C> {
    context: C,
    groups: chain::List<tail::raw::Block<credit::Header<S>, Entry<S>>>,
    thread: marker::PhantomData<(ThreadBound, storage::Invariant<T, C>)>,
}

impl<T: Copy, S: Copy, C> Owner<T, S, C> {
    pub const fn new(context: C) -> Self {
        Self {
            context,
            groups: chain::List::new(),
            thread: marker::PhantomData,
        }
    }

    pub fn context(&self) -> &C {
        &self.context
    }

    pub fn try_slots(
        &self,
        capacity: num::NonZero<u32>,
    ) -> Result<storage::Slots<'_, T, S, C>, alloc::Error> {
        Ok(storage::Slots {
            block: self.try_block(capacity)?,
            context: &self.context,
            invariant: marker::PhantomData,
        })
    }

    fn try_block(&self, capacity: num::NonZero<u32>) -> Result<credit::Block<'_, S>, alloc::Error> {
        let count = capacity.get() as usize;
        let mut selected: Option<(usize, credit::Block<'_, S>)> = None;
        for raw in self.groups.iter() {
            if !raw.header().value.available.get() {
                continue;
            }
            let Some(block) = tail::raw::Portion::try_new(raw, capacity) else {
                continue;
            };
            let len = raw.len();
            if selected.as_ref().is_none_or(|other| len < other.0) {
                selected = Some((len, block));
            }
            if len / 2 < count {
                break;
            }
        }
        if let Some((_, block)) = selected {
            let group = &block.header().value;
            group.available.set(false);
            for entry in block.as_slice() {
                entry.state.set(storage::State::Idle);
            }
            group.attachment.set(storage::Attachment::Active);
            return Ok(block);
        }
        let extent = count.checked_next_power_of_two().ok_or(alloc::Overflow)?;
        let memory = tail::Plan::try_new(extent)?.try_allocate()?;
        let mut fill = memory.fill(credit::Header::new(storage::Group::new()));
        let block = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => vacant.insert(Entry::new()),
                ops::ControlFlow::Break(block) => break block,
            };
        };
        tail::raw::Portion::try_new(self.groups.push(block), capacity).ok_or(alloc::Error::Overflow)
    }
}

impl Owner<ready::Stored, credit::Wake, ready::Arena> {
    pub(in crate::driver) fn try_new(plan: settings::Plan<'_>) -> Result<Self, alloc::Error> {
        Ok(Self::new(ready::Arena::new(plan)?))
    }

    pub(in crate::driver) fn try_storage<'d>(
        &'d self,
        cap: conn::Capacity,
        driver: driver::Invariant<'d>,
    ) -> Result<mem::Lease<credit::Storage<'d>>, alloc::Error> {
        let block = self.try_block(cap.count())?;
        Ok(mem::Lease::new(
            credit::Storage {
                context: &self.context,
                driver,
            },
            block,
        ))
    }
}

const _: () = {
    use std::{mem, num};

    assert!(
        mem::size_of::<Owner<num::NonZero<u64>, num::NonZero<u8>, ()>>() == mem::size_of::<usize>()
    );
};
