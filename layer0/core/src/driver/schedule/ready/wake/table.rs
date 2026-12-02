use std::{
    cell::Cell,
    marker,
    mem::{self, MaybeUninit},
    ptr,
};

use o3::{
    alloc::BoxSliceExt,
    base::marker::ThreadBound,
    depot::{
        self, capacity,
        queue::{links, resident},
    },
};

use crate::driver::{
    self,
    schedule::{
        app,
        ready::{
            self,
            wake::{self, Drain, Once, Position, Waker, resident::one},
        },
    },
};

/// One wake per exact identity with an active-only FIFO.
pub struct Table<'d> {
    driver: driver::Reference<'d>,
    entries: Box<[depot::raw::Node<Cell<mem::MaybeUninit<ready::Retained<'d>>>>]>,
    thread: marker::PhantomData<ThreadBound>,
    links: links::raw::Chain,
    draining: Cell<bool>,
}

/// Linear ownership of one exact table slot.
pub struct Registration<'target, 'd: 'target> {
    active: Option<(&'target Table<'d>, links::Index)>,
}

#[derive(Clone, Copy, Eq, PartialEq, Debug)]
#[must_use = "a rejected wake registration must be handled"]
pub enum Error {
    Slot(resident::Bounds<usize>),
    Active { position: wake::Position },
    Draining { position: wake::Position },
    Occupied { position: wake::Position },
}

impl<'d> Table<'d> {
    pub fn try_new(
        driver: driver::Reference<'d>,
        capacity: usize,
    ) -> Result<Self, resident::Error> {
        let count = capacity::Count::try_from(capacity).map_err(resident::Error::Capacity)?;
        let mut entries: Box<
            [MaybeUninit<depot::raw::Node<Cell<MaybeUninit<ready::Retained<'d>>>>>],
        > = <Box<[_]> as BoxSliceExt<_>>::try_uninit(count.get())?;
        for (index, row) in entries.iter_mut().enumerate() {
            row.write(depot::raw::Node::vacant(
                Cell::new(MaybeUninit::uninit()),
                index as u32,
                u32::MAX,
            ));
        }
        // SAFETY: every entry of the admitted compact extent is initialized above.
        let entries = unsafe { entries.assume_init() };
        Ok(Self {
            driver,
            entries,
            thread: marker::PhantomData,
            links: links::raw::Chain::new(),
            draining: Cell::new(false),
        })
    }

    pub fn try_register<'target>(
        &'target self,
        position: usize,
        wait: &mut Registration<'target, 'd>,
        wake: &Waker<'d>,
    ) -> Result<(), Error> {
        let index = self.try_index(position).map_err(Error::Slot)?;
        // SAFETY: this check admits the index to this unchanged table.
        Self::try_keep(unsafe { depot::raw::Proof::new((self, index)) }, wait, wake)
    }

    pub fn try_wake_one(&self, position: usize) -> Result<Once, resident::Bounds<usize>> {
        let index = self.try_index(position)?;
        // SAFETY: this check admits the index to this unchanged table.
        Ok(Self::wake_one(unsafe {
            depot::raw::Proof::new((self, index))
        }))
    }

    fn try_index(&self, position: usize) -> Result<links::Index, resident::Bounds<usize>> {
        links::Index::try_new(position)
            .filter(|index| index.get() < self.entries.len())
            .ok_or(resident::Bounds::new(position, self.entries.len()))
    }

    pub fn try_keep<'target>(
        source: depot::raw::Proof<(&'target Self, links::Index), capacity::Physical>,
        wait: &mut Registration<'target, 'd>,
        wake: &Waker<'d>,
    ) -> Result<(), Error> {
        let (owner, index) = source.into_inner();
        let position = Position::new(index.get());
        if owner.draining.get() {
            return Err(Error::Draining { position });
        }
        match wait.active {
            Some((table, active)) => {
                if !ptr::eq(table, owner) || active != index {
                    return Err(Error::Active { position });
                }
                // SAFETY: this affine registration retains this admitted table index.
                let node = unsafe { owner.entries.get_unchecked(index.get()) };
                node.set(MaybeUninit::new(*wake.key()));
                if !index.is_linked(node.hook()) {
                    // SAFETY: an active unlinked registration is parked outside the chain.
                    unsafe {
                        owner
                            .links
                            .link_back::<0, _>(owner.entries.as_ref(), index, node.hook())
                    };
                }
            }
            None => {
                // SAFETY: the caller admitted this index to the fixed extent.
                let node = unsafe { owner.entries.get_unchecked(index.get()) };
                if !node.hook().is_vacant(index.get()) {
                    return Err(Error::Occupied { position });
                }
                node.set(MaybeUninit::new(*wake.key()));
                // SAFETY: this vacant hook is initialized and belongs to this chain's store.
                unsafe {
                    owner
                        .links
                        .link_back::<0, _>(owner.entries.as_ref(), index, node.hook())
                };
                wait.active = Some((owner, index));
            }
        }
        Ok(())
    }

    pub fn wake_one(source: depot::raw::Proof<(&Self, links::Index), capacity::Physical>) -> Once {
        let (owner, index) = source.into_inner();
        // SAFETY: the caller admitted this index to the fixed extent.
        let node = unsafe { owner.entries.get_unchecked(index.get()) };
        if !index.is_linked(node.hook()) {
            return one(owner.driver, None);
        }
        // SAFETY: the same node remains linked in this table's reciprocal chain.
        unsafe {
            owner
                .links
                .detach_hook::<false, 0, _>(owner.entries.as_ref(), index, node.hook())
        }
        .0
        .park();
        // SAFETY: detaching consumed the only delivery of this initialized key.
        one(
            owner.driver,
            Some(unsafe { node.as_ptr().read().assume_init() }),
        )
    }

    pub fn drain_one(&self, work: app::Work<'_, 'd>) -> Drain {
        if !self.draining.get() {
            return Drain::Empty;
        }
        let Some(index) = self.links.first() else {
            self.draining.set(false);
            return Drain::Empty;
        };
        let Some(_permit) = work.permit() else {
            work.defer();
            return Drain::Exhausted;
        };
        // SAFETY: admission cannot reenter this table; this is still its live front.
        let node = unsafe { self.entries.get_unchecked(index.get()) };
        unsafe {
            self.links
                .detach_hook::<true, 0, _>(self.entries.as_ref(), index, node.hook())
        }
        .0
        .park();
        // SAFETY: the front owned one initialized key and its only delivery is removed.
        let target = unsafe { node.as_ptr().read().assume_init() };
        target.wake(self.driver);
        Drain::Woke
    }

    pub fn has_waiters(&self) -> bool {
        !self.links.is_empty()
    }

    pub fn begin_drain(&self) {
        self.draining.set(true);
    }

    pub fn is_draining(&self) -> bool {
        self.draining.get()
    }
}

impl Default for Registration<'_, '_> {
    fn default() -> Self {
        Self::new()
    }
}

impl Registration<'_, '_> {
    pub const fn new() -> Self {
        Self { active: None }
    }

    pub fn clear(&mut self) {
        *self = Self::new();
    }
}

impl Drop for Registration<'_, '_> {
    fn drop(&mut self) {
        let Some((table, index)) = self.active else {
            return;
        };
        // SAFETY: the affine registration retains this exact admitted table index.
        let node = unsafe { table.entries.get_unchecked(index.get()) };
        if node.hook().try_unpark(index).is_none() {
            // SAFETY: an active nonparked registration owns this linked hook.
            unsafe {
                table
                    .links
                    .detach_hook::<false, 0, _>(table.entries.as_ref(), index, node.hook())
            }
            .0
            .idle();
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Registration<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Registration<'static, 'static>>() == mem::align_of::<usize>());
};
