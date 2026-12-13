use std::{cell::Cell, mem::ManuallyDrop, num::NonZero, ops};

use o3::{alloc, alloc::tail, base::marker::ThreadBound, depot::arena::linked::chain, mem};

use crate::driver::{
    self,
    receive::credit::{self, Arm, Wake},
    route::table::conn,
    schedule::ready,
    settings,
};

pub(in crate::driver) struct Owner {
    context: ready::Arena,
    groups: chain::List<tail::raw::Block<credit::Header, Entry>>,
    _thread: ThreadBound,
}

impl Owner {
    pub(in crate::driver) fn try_new(plan: settings::Plan<'_>) -> Result<Self, alloc::Error> {
        Ok(Self {
            context: ready::Arena::new(plan)?,
            groups: chain::List::new(),
            _thread: ThreadBound::NEW,
        })
    }

    pub(in crate::driver) fn context(&self) -> &ready::Arena {
        &self.context
    }

    pub(in crate::driver) fn try_storage<'d>(
        &'d self,
        cap: conn::Capacity,
        driver: driver::Invariant<'d>,
    ) -> Result<mem::Lease<credit::Storage<'d>>, alloc::Error> {
        Ok(mem::Lease::new(
            credit::Storage {
                context: &self.context,
                driver,
            },
            self.try_block(cap.count())?,
        ))
    }

    fn try_block(&self, capacity: NonZero<u32>) -> Result<credit::Block<'_>, alloc::Error> {
        let count = capacity.get() as usize;
        let mut selected: Option<(usize, credit::Block<'_>)> = None;
        for raw in self.groups.iter() {
            if !matches!(raw.header().value.0.get(), Attachment::Available) {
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
            block.header().value.0.set(Attachment::Active);
            for entry in block.as_slice() {
                entry.state.set(State::Idle);
            }
            return Ok(block);
        }
        let extent = count.checked_next_power_of_two().ok_or(alloc::Overflow)?;
        let memory = tail::Plan::try_new(extent)?.try_allocate()?;
        let mut fill = memory.fill(credit::Header::new(Group(Cell::new(Attachment::Active))));
        let block = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => vacant.insert(Entry {
                    state: Cell::new(State::Idle),
                }),
                ops::ControlFlow::Break(block) => break block,
            };
        };
        tail::raw::Portion::try_new(self.groups.push(block), capacity).ok_or(alloc::Error::Overflow)
    }
}

#[derive(Clone, Copy)]
enum Attachment {
    Active,
    Retired(NonZero<usize>),
    Available,
}

pub struct Group(Cell<Attachment>);

impl Group {
    pub(super) fn retire(&self, entries: &[Entry]) {
        self.remaining(entries.iter().filter(|entry| entry.is_held()).count());
    }

    fn remaining(&self, count: usize) {
        self.0.set(match NonZero::new(count) {
            Some(left) => Attachment::Retired(left),
            None => Attachment::Available,
        });
    }
}

#[derive(Clone, Copy)]
pub(super) enum State {
    Idle,
    Held,
    Ready(Wake),
    Detached,
    DetachedHeld,
}

pub struct Entry {
    pub(super) state: Cell<State>,
}

impl Entry {
    pub(super) fn arm<'d>(
        &'d self,
        group: &'d Group,
        context: &'d ready::Arena,
        target: ready::Stored,
    ) -> Result<Lease<'d>, Arm> {
        match self.state.get() {
            State::Idle => {}
            State::Held | State::Ready(..) => return Err(Arm::Busy),
            State::Detached | State::DetachedHeld => return Err(Arm::Detached),
        }
        self.state.set(State::Held);
        Ok(Lease {
            entry: self,
            group,
            context,
            target,
        })
    }

    pub(super) fn is_active(&self) -> bool {
        matches!(
            self.state.get(),
            State::Held | State::Ready(..) | State::DetachedHeld
        )
    }

    pub(super) fn is_held(&self) -> bool {
        matches!(self.state.get(), State::Held | State::DetachedHeld)
    }

    pub(super) fn take(&self) -> Option<Wake> {
        let State::Ready(signal) = self.state.get() else {
            return None;
        };
        self.state.set(State::Idle);
        Some(signal)
    }

    pub(super) fn detach(&self) {
        match self.state.get() {
            State::Idle | State::Ready(..) => self.state.set(State::Detached),
            State::Held => self.state.set(State::DetachedHeld),
            State::Detached | State::DetachedHeld => {}
        }
    }
}

#[must_use = "dropping a lease cancels the armed slot"]
pub(super) struct Lease<'d> {
    pub(super) entry: &'d Entry,
    group: &'d Group,
    pub(super) context: &'d ready::Arena,
    pub(super) target: ready::Stored,
}

impl<'d> Lease<'d> {
    pub(super) fn complete(self) -> Option<ManuallyDrop<Self>> {
        let lease = ManuallyDrop::new(self);
        lease.retire()?;
        Some(lease)
    }

    fn retire(&self) -> Option<&'d Entry> {
        if let Attachment::Retired(owners) = self.group.0.get() {
            self.group.remaining(owners.get() - 1);
            return None;
        }
        if matches!(self.entry.state.get(), State::Held) {
            return Some(self.entry);
        }
        self.entry.state.set(State::Detached);
        None
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        if let Some(entry) = self.retire() {
            entry.state.set(State::Idle);
        }
    }
}

const _: () = {
    assert!(size_of::<Group>() == 2 * size_of::<usize>());
    assert!(size_of::<Entry>() == 1);
    assert!(size_of::<Lease<'_>>() == 4 * size_of::<usize>());
    assert!(size_of::<Option<Lease<'_>>>() == size_of::<Lease<'_>>());
};
