use std::{mem, num};

use o3::depot::{
    self, capacity,
    queue::resident::{
        self,
        fifo::{Index, Scope},
    },
};

use crate::{
    driver,
    driver::schedule::{
        app,
        ready::{
            self, wake,
            wake::{
                Drain, Once, Waker,
                fanout::storage::Step,
                resident::{drain, one},
            },
        },
    },
};

/// Bounded FIFO wakes with a constructor-proved lane extent.
pub struct Queue<'d, L = num::NonZero<usize>> {
    driver: driver::Reference<'d>,
    inner: resident::Lanes<ready::Retained<'d>, L>,
}

/// Linear ownership of one resident queue slot.
#[repr(transparent)]
pub struct Registration<'target, 'd: 'target, L = num::NonZero<usize>> {
    pub(super) inner: resident::Lease<'target, ready::Retained<'d>, L>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[must_use = "a rejected wake registration must be handled"]
pub enum Error {
    Lane(resident::Bounds<num::NonZero<u32>>),
    Active { position: wake::Position },
    Draining { position: wake::Position },
    Full { position: wake::Position },
}

impl From<resident::Reject> for Error {
    fn from(error: resident::Reject) -> Self {
        match error {
            resident::Reject::Active { index } => Self::Active {
                position: wake::Position::new(index),
            },
            resident::Reject::Draining { index } => Self::Draining {
                position: wake::Position::new(index),
            },
            resident::Reject::Full { index } => Self::Full {
                position: wake::Position::new(index),
            },
        }
    }
}

impl<'d, L> Queue<'d, L> {
    pub fn try_new(
        driver: driver::Reference<'d>,
        capacity: usize,
        lanes: L,
    ) -> Result<Self, resident::Error>
    where
        L: resident::Extent,
    {
        Ok(Self {
            driver,
            inner: resident::Lanes::try_new(capacity, lanes)?,
        })
    }
}

impl<'d> Queue<'d> {
    /// Wakes one entry in the lane retained by this exact queue's physical proof.
    pub fn wake_one(source: depot::raw::Proof<(&Self, usize), capacity::Physical>) -> Once {
        let (queue, index) = source.into_inner();
        // SAFETY: Queue retains this same FIFO and its unchanged lane extent.
        let lane =
            resident::Lanes::<_>::lane(unsafe { depot::raw::Proof::new((&queue.inner, index)) });
        one(queue.driver, lane.take_one())
    }

    /// Creates one queue and borrows its source under a fresh invariant scope.
    pub fn try_with<S, R>(
        driver: driver::Reference<'d>,
        capacity: usize,
        lanes: num::NonZero<usize>,
        source: S,
        run: impl for<'scope> FnOnce(&'scope S, Queue<'d, Scope<'scope>>) -> R,
    ) -> Result<R, resident::Error> {
        resident::Lanes::try_with(capacity, lanes, source, |source, inner| {
            run(source, Queue { driver, inner })
        })
    }

    pub fn try_wake_one(
        &self,
        position: usize,
    ) -> Result<Once, resident::Bounds<num::NonZero<u32>>> {
        let lane = self.inner.try_lane(position)?;
        Ok(one(self.driver, lane.take_one()))
    }
}

impl<'scope, 'd> Queue<'d, Scope<'scope>> {
    pub fn try_index(
        &self,
        position: usize,
    ) -> Result<Index<'scope>, resident::Bounds<num::NonZero<u32>>> {
        self.inner.try_index(position)
    }

    pub fn wake_one(&self, index: Index<'scope>) -> Once {
        one(self.driver, self.inner.lane(index).take_one())
    }
}

impl<'d, const N: usize> Queue<'d, resident::Fixed<N>> {
    pub fn wake_one<const I: usize>(&self) -> Once {
        one(self.driver, self.inner.lane::<I>().take_one())
    }
}

impl<'d, L> Queue<'d, L> {
    /// Cancels the registration, forwarding a taken wake within its original lane.
    /// Active drains retain their work; successful admission uses `clear`.
    pub fn cancel(&self, slot: &mut Registration<'_, 'd, L>) -> Once {
        one(self.driver, slot.inner.cancel())
    }

    /// Wakes one registration from lane zero.
    pub fn wake_first(&self) -> Once {
        one(self.driver, self.inner.first().take_one())
    }

    pub fn wake_next(&self) -> Once {
        one(self.driver, self.inner.take_next())
    }

    pub fn has_waiters(&self) -> bool {
        self.inner.has_waiters()
    }

    pub fn begin_drain(&self) {
        self.inner.begin_drain();
    }

    pub fn is_draining(&self) -> bool {
        self.inner.is_draining()
    }

    pub fn drain_one(&self, work: app::Work<'_, 'd>) -> Drain {
        drain::one(
            self.driver,
            work,
            || self.inner.is_draining() && self.inner.has_waiters(),
            || self.inner.drain_next().map(Step::Item),
        )
    }
}

impl<'target, 'd> Registration<'target, 'd> {
    /// Registers in the lane retained by this exact queue's physical proof.
    pub fn try_keep(
        &mut self,
        source: depot::raw::Proof<(&'target Queue<'d>, usize), capacity::Physical>,
        wake: &Waker<'d>,
    ) -> Result<(), resident::Reject> {
        let (queue, index) = source.into_inner();
        // SAFETY: Queue retains this same FIFO and its unchanged lane extent.
        let lane =
            resident::Lanes::<_>::lane(unsafe { depot::raw::Proof::new((&queue.inner, index)) });
        lane.try_keep(&mut self.inner, *wake.key())
    }

    pub fn try_register(
        &mut self,
        queue: &'target Queue<'d>,
        position: usize,
        wake: &Waker<'d>,
    ) -> Result<(), Error> {
        let lane = queue.inner.try_lane(position).map_err(Error::Lane)?;
        lane.try_keep(&mut self.inner, *wake.key())
            .map_err(Error::from)
    }
}

impl<'target, 'scope, 'd> Registration<'target, 'd, Scope<'scope>> {
    pub fn try_register(
        &mut self,
        queue: &'target Queue<'d, Scope<'scope>>,
        index: Index<'scope>,
        wake: &Waker<'d>,
    ) -> Result<(), resident::Reject> {
        queue
            .inner
            .lane(index)
            .try_keep(&mut self.inner, *wake.key())
    }
}

impl<'target, 'd, const N: usize> Registration<'target, 'd, resident::Fixed<N>> {
    pub fn try_register<const I: usize>(
        &mut self,
        queue: &'target Queue<'d, resident::Fixed<N>>,
        wake: &Waker<'d>,
    ) -> Result<(), resident::Reject> {
        queue
            .inner
            .lane::<I>()
            .try_keep(&mut self.inner, *wake.key())
    }
}

impl<'target, 'd, L> Registration<'target, 'd, L> {
    /// Registers one wake in the constructor-proved first lane.
    pub fn try_first(
        &mut self,
        queue: &'target Queue<'d, L>,
        wake: &Waker<'d>,
    ) -> Result<(), resident::Reject> {
        queue.inner.first().try_keep(&mut self.inner, *wake.key())
    }
}

impl<L> Default for Registration<'_, '_, L> {
    fn default() -> Self {
        Self::new()
    }
}

impl<L> Registration<'_, '_, L> {
    pub const fn new() -> Self {
        Self {
            inner: resident::Lease::new(),
        }
    }

    pub fn is_active(&self) -> bool {
        self.inner.is_active()
    }

    pub fn clear(&mut self) {
        *self = Self::new();
    }
}

const _: () = {
    assert!(mem::size_of::<Registration<'static, 'static>>() == 2 * mem::size_of::<usize>());
    assert!(mem::align_of::<Registration<'static, 'static>>() == mem::align_of::<usize>());
    assert!(
        size_of::<Registration<'static, 'static, resident::Fixed<1>>>() == 2 * size_of::<usize>()
    );
    assert!(size_of::<Queue<'static, resident::Fixed<1>>>() == size_of::<Queue<'static>>());
    assert!(size_of::<Queue<'static, Scope<'static>>>() == size_of::<Queue<'static>>());
    assert!(size_of::<Index<'static>>() == size_of::<u32>());
    assert!(size_of::<Registration<'static, 'static, Scope<'static>>>() == 2 * size_of::<usize>());
};
