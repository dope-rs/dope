use std::{cell::Cell, marker, mem::MaybeUninit, num::NonZero, ops::ControlFlow};

use o3::{
    alloc::{self, tail},
    base::num::{Epoch, Step as _},
};

use crate::driver::{
    self, receive, route,
    schedule::ready::{self, Arena, Capacity, DispatchKey, DynamicIndex, Stale, state},
    settings,
};

pub(in crate::driver::schedule::ready) struct Row {
    epoch: Cell<Epoch>,
    meta: Cell<u64>,
    root: state::State,
}

impl Row {
    /// Sentinels use the reserved auxiliary bits of a route word.
    const VACANT: u64 = u64::MAX;
    const FRESH: u64 = u64::MAX - 1;

    fn new() -> Self {
        Self {
            epoch: Cell::new(Epoch::INITIAL),
            meta: Cell::new(Self::FRESH),
            root: state::State::new(ready::Generation::INITIAL, ready::Kind::Free),
        }
    }

    fn admit(&self, epoch: Epoch) -> Result<(), Error> {
        let meta = self.meta.get();
        if meta < Self::FRESH {
            return Err(Error::Occupied);
        }
        if meta == Self::VACANT && self.epoch.get() >= epoch {
            return Err(Error::Stale);
        }
        Ok(())
    }

    fn is_live(&self, epoch: Epoch) -> bool {
        self.meta.get() < Self::FRESH && self.epoch.get() == epoch
    }

    fn root(&self) -> Option<ready::Generation> {
        match self.root.kind() {
            ready::Kind::Free => self.root.set_kind(ready::Kind::Dispatch),
            ready::Kind::Dispatch => {}
            ready::Kind::Retired => return None,
            _ => unreachable!("streamroot"),
        }
        Some(self.root.generation())
    }

    fn retire_root(&self) {
        if self.root.kind() != ready::Kind::Dispatch {
            return;
        }
        if let Some(epoch) = self.root.generation().next() {
            self.root.set_epoch(epoch);
            self.root.set_kind(ready::Kind::Free);
        } else {
            self.root.set_kind(ready::Kind::Retired);
        }
    }

    pub(in crate::driver::schedule::ready) fn target(&self) -> Option<route::Token> {
        let meta = self.meta.get();
        if meta >= Self::FRESH {
            return None;
        }
        Some(route::Token::restore(self.epoch.get(), meta))
    }

    pub(in crate::driver::schedule::ready) fn wake(
        &self,
        arena: &Arena,
        index: DynamicIndex,
        epoch: Epoch,
    ) -> Result<(), Stale> {
        if !self.is_live(epoch) {
            return Err(Stale);
        }
        arena.ready.insert(index);
        Ok(())
    }
}

pub(in crate::driver::schedule::ready) struct Table {
    block: Option<tail::raw::Block<Layout, Row>>,
}

struct Layout {
    base: u32,
    ends: [u32; route::CAPACITY],
}

impl Table {
    pub(in crate::driver::schedule::ready) fn try_new(
        plan: settings::Plan<'_>,
    ) -> Result<Self, alloc::Error> {
        let config = plan.config();
        let base = config.file_slots().capacity().raw();
        let count = config.streams().count().get();
        if count == 0 {
            return Ok(Self { block: None });
        }
        let mut end = 0;
        let ends = config.by_route().map(|count| {
            end += count;
            end
        });
        let layout = Layout { base, ends };
        let mut fill = tail::Plan::try_new(count)?.try_allocate()?.fill(layout);
        loop {
            fill = match fill.next() {
                ControlFlow::Continue(vacant) => vacant.insert(Row::new()),
                ControlFlow::Break(block) => return Ok(Self { block: Some(block) }),
            };
        }
    }

    fn view(&self) -> Option<tail::raw::View<'_, Layout, Row>> {
        self.block.as_ref().map(tail::raw::View::new)
    }

    pub(in crate::driver::schedule::ready) fn at(&self, index: DynamicIndex) -> Option<&Row> {
        let view = self.view()?;
        let slot = index.raw().checked_sub(view.header().base)?;
        view.as_slice().get(slot as usize)
    }

    pub(in crate::driver::schedule::ready) fn is_root(&self, key: ready::Stored) -> bool {
        self.at(key.dense()).is_some_and(|row| {
            row.root.kind() == ready::Kind::Dispatch && row.root.generation() == key.epoch()
        })
    }
}

pub struct Range<'d, Tag: route::App> {
    driver: driver::Reference<'d>,
    first: NonZero<u32>,
    rows: &'d [Row],
    tag: marker::PhantomData<Tag>,
}

impl<Tag: route::App> Copy for Range<'_, Tag> {}

impl<Tag: route::App> Clone for Range<'_, Tag> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<'d, Tag: route::App> Range<'d, Tag> {
    pub fn get(driver: driver::Reference<'d>) -> Result<Self, Error> {
        let view = driver
            .ready()
            .arena()
            .streams
            .view()
            .ok_or(Error::Capacity)?;
        let layout = view.header();
        let id = Tag::ID.raw() as usize;
        let first = if id == 0 { 0 } else { layout.ends[id - 1] };
        let end = layout.ends[id];
        if first == end {
            return Err(Error::Capacity);
        }
        let rows = view
            .as_slice()
            .get(first as usize..end as usize)
            .ok_or(Error::Capacity)?;
        let first = NonZero::<u32>::MIN.saturating_add(layout.base + first);
        Ok(Self {
            driver,
            first,
            rows,
            tag: marker::PhantomData,
        })
    }

    pub const fn count(self) -> usize {
        self.rows.len()
    }

    pub(crate) fn admit(self, target: route::Operation<'d, Tag>) -> Result<Vacant<'d>, Error> {
        let token = target.into_token();
        let slot = token.slot().raw();
        let driver = self.driver;
        let row = self.rows.get(slot as usize).ok_or(Error::Capacity)?;
        let index = DynamicIndex::from_code(self.first.saturating_add(slot));
        let epoch = token.epoch();
        row.admit(epoch)?;
        Ok(Vacant {
            target: Target {
                driver,
                epoch,
                index,
                row,
            },
            meta: token.metadata(),
        })
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Capacity,
    Occupied,
    Stale,
}

#[derive(Clone, Copy)]
pub struct Target<'d> {
    driver: driver::Reference<'d>,
    epoch: Epoch,
    index: DynamicIndex,
    row: &'d Row,
}

impl<'d> Target<'d> {
    pub fn wake(self) -> Result<(), Stale> {
        let arena = self.driver.ready().arena();
        self.row.wake(arena, self.index, self.epoch)
    }

    pub(in crate::driver) fn parts(self) -> (driver::Reference<'d>, NonZero<u32>, Epoch) {
        (self.driver, self.index.0, self.epoch)
    }

    pub(in crate::driver) fn is_live(self) -> bool {
        self.row.is_live(self.epoch)
    }
}

pub struct Lease<'d> {
    target: Target<'d>,
    root: Option<DispatchKey<'d, true>>,
}

pub(crate) struct Vacant<'d> {
    target: Target<'d>,
    meta: u64,
}

impl<'d> Vacant<'d> {
    /// # Safety
    /// No code may modify this row between admission and publication.
    pub(crate) unsafe fn publish(self) -> Lease<'d> {
        self.install()
    }

    fn install(self) -> Lease<'d> {
        let target = self.target;
        target.row.epoch.set(target.epoch);
        target.row.meta.set(self.meta);
        Lease { target, root: None }
    }
}

impl<'d> Lease<'d> {
    pub fn try_new<Tag: route::App>(
        range: Range<'d, Tag>,
        target: route::Operation<'d, Tag>,
    ) -> Result<Self, Error> {
        Ok(range.admit(target)?.install())
    }

    pub const fn target(&self) -> Target<'d> {
        self.target
    }

    /// Admits a task root that wakes this lease's existing ready index.
    pub fn try_root(&mut self) -> Result<ready::Target<'d>, Capacity> {
        let key = self.try_key()?;
        Ok(ready::Target::new(self.target.driver, key))
    }

    pub(crate) fn try_root_in(
        &mut self,
        place: &mut MaybeUninit<ready::Target<'d>>,
    ) -> Result<(), Capacity> {
        let key = self.try_key()?;
        place.write(ready::Target::new(self.target.driver, key));
        Ok(())
    }

    fn try_key(&mut self) -> Result<ready::Key<'d>, Capacity> {
        if let Some(epoch) = self.target.row.root() {
            return Ok(ready::Key::from_index(self.target.index.0, epoch));
        }
        if let Some(root) = &self.root {
            return Ok(root.key());
        }
        let entries = &self.target.driver.ready().arena().entries;
        let slot = entries.pool.claim(&entries.slots).ok_or(Capacity::new(0))?;
        let root = entries.slots.stream(slot, self.target.index);
        let key = root.key();
        self.root = Some(root);
        Ok(key)
    }
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let target = self.target;
        let arena = target.driver.ready().arena();
        if let Some(root) = self.root.take() {
            arena.free_route(root);
        }
        target.row.retire_root();
        receive::Registration::clear(target);
        target.row.meta.set(Row::VACANT);
        arena.ready.remove(target.index);
    }
}
