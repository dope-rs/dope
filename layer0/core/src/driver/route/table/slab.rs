use o3::{
    alloc,
    base::cell::region,
    depot::{
        self,
        arena::slab::sibling::{self, Pending, Shared},
        capacity,
    },
};

use crate::driver::{
    route,
    route::table::{self, MAX, Paired, borrows},
};

#[repr(transparent)]
pub struct Slab<T, Tag: route::Tag, C = ()> {
    inner: sibling::Table<table::Storage<T, Tag>, C>,
}

type Bound<'d, P, T, Tag, F, R, D, C> = (
    Slab<T, Tag, Paired<'d, P, F, C>>,
    Shared<'d, P, MAX, Pending<R, MAX>>,
    Shared<'d, P, MAX, D>,
);

impl<T, Tag: route::Tag, F, R, D, C> Slab<T, Tag, (F, (Pending<R, MAX>, (D, C)))> {
    pub fn bind<'d, P, M>(self, seed: region::Seed<'d, P, M>) -> Bound<'d, P, T, Tag, F, R, D, C> {
        let (inner, pending, detached) = self.inner.bind(seed);
        (Slab { inner }, pending, detached)
    }
}

impl<T, Tag: route::Tag> Slab<T, Tag> {
    /// Reserves the complete typed target table transactionally.
    pub fn try_new(cap: table::Capacity) -> Result<Self, alloc::Error> {
        Ok(Self {
            inner: sibling::Table::new(table::Storage::try_new(cap.0)?),
        })
    }

    pub fn try_pair<C: sibling::Column>(
        self,
        columns: C,
    ) -> Result<Slab<T, Tag, C>, depot::Bounds> {
        Ok(Slab {
            inner: self.inner.try_pair(columns)?,
        })
    }
}

impl<T, Tag: route::Tag, C> Slab<T, Tag, C> {
    pub fn columns(&self) -> &C {
        self.inner.columns()
    }

    /// Returns the immutable extent admitted when this route table was allocated.
    pub fn capacity(&self) -> table::Capacity {
        table::Capacity(self.inner.capacity())
    }

    pub fn len(&self) -> capacity::Count {
        self.inner.len()
    }

    /// Returns capacity minus the number of initialized values.
    ///
    /// Forgotten reservations are included, so this is an upper bound on
    /// reservable slots. Reservation still reports `Full` or `IdentityExhausted`.
    pub fn available(&self) -> capacity::Count {
        let total = self.inner.capacity();
        let occupied = self.inner.len();
        capacity::Count::new(total.raw() - occupied.raw())
    }

    pub fn is_empty(&self) -> bool {
        self.inner.len() == capacity::Count::EMPTY
    }

    pub fn iter_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.inner.iter_mut()
    }

    pub fn get(&self, parts: table::Parts<Tag>) -> Option<&T> {
        self.inner.get(parts.external())
    }

    pub fn contains(&self, parts: table::Parts<Tag>) -> bool {
        self.get(parts).is_some()
    }

    pub fn access(&mut self) -> borrows::Access<'_, T, Tag, C> {
        borrows::Access(&mut self.inner)
    }
}
