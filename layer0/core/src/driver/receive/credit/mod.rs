//! Driver-owned exact retained scheduling credits.

use crate::driver::route::indices;

pub mod error;
pub mod storage;
use storage::{Entry, Group};

use std::mem::{align_of, size_of};

use o3::{
    alloc::tail,
    depot::{self, arena::linked::chain, index::Initialized},
    mem,
    mem::lease,
};

use crate::{
    driver,
    driver::{route, schedule::ready},
};

type Header<S> = chain::Node<Group, Entry<S>>;
type Block<'a, S> = tail::raw::Portion<'a, Header<S>, Entry<S>>;

pub struct Storage<'d> {
    context: &'d ready::Arena,
    driver: driver::Invariant<'d>,
}

impl<'d> mem::Return for Storage<'d> {
    type Item = Block<'d, Wake>;

    fn return_item(self, block: Self::Item) {
        block.header().value.retire(block.as_slice());
    }
}

/// Exact reason for scheduling the connection that owns a returned credit.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum Wake {
    Returned = 1,
    Retry = 2,
    StaleReturned = 3,
    StaleRetry = 4,
}

/// Ready state observed while reclaiming one retained credit.
pub enum Take {
    Idle,
    Ready(Wake),
}

/// Route-branded identity of one receive-credit owner.
///
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Id<'d, ID: route::Tag> {
    target: route::Operation<'d, ID>,
}

impl<ID: route::Tag> PartialEq for Id<'_, ID> {
    fn eq(&self, other: &Self) -> bool {
        self.target == other.target
    }
}

impl<ID: route::Tag> Eq for Id<'_, ID> {}

impl<'d, ID: route::Tag> Id<'d, ID> {
    /// Binds a route operation as a receive-credit identity.
    pub const fn new(target: route::Operation<'d, ID>) -> Self {
        Self { target }
    }

    /// Projects the bounded storage slot without erasing this operation identity.
    pub const fn slot(self) -> indices::SlotIndex {
        self.target.into_token().slot()
    }
}

/// An armed credit that cancels silently unless its consumer claims it.
#[must_use = "an armed credit must be claimed or cancelled"]
pub struct Pending<'d, ID: route::Tag> {
    lease: storage::Lease<'d, ready::Stored, Wake, ready::Arena>,
    driver: driver::Invariant<'d>,
    target: route::Operation<'d, ID>,
}

impl<'d, ID: route::Tag> Pending<'d, ID> {
    pub fn id(&self) -> Id<'d, ID> {
        Id::new(self.target)
    }

    pub fn claim(self) -> Held<'d, ID> {
        Held {
            lease: Return::new(self.lease, self.driver),
            target: self.target,
        }
    }

    pub fn cancel(self) {
        drop(self.lease);
    }
}

/// A claimed credit whose default terminal transition returns a resource.
#[must_use = "dropping a held credit returns its receive resource"]
pub struct Held<'d, ID: route::Tag> {
    lease: Return<'d>,
    target: route::Operation<'d, ID>,
}

impl<'d, ID: route::Tag> Held<'d, ID> {
    pub fn id(&self) -> Id<'d, ID> {
        Id::new(self.target)
    }

    pub fn cancel(self) {
        self.lease.cancel();
    }

    pub fn retry(self) {
        self.lease.retry();
    }

    pub fn into_return(self) -> Return<'d> {
        self.lease
    }
}

/// Generation-checked, non-owning access to one retained-credit slot.
/// Arming adds the exact route and driver-owned readiness target atomically.
#[derive(Clone, Copy)]
pub struct Control<'d> {
    key: storage::Key<'d, ready::Stored, Wake, ready::Arena>,
    driver: driver::Invariant<'d>,
}

impl<'d> Control<'d> {
    pub fn arm<ID: route::Tag>(
        self,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<Pending<'d, ID>, error::Arm> {
        let lease = self.key.arm(ready.key().raw())?;
        Ok(Pending {
            lease,
            driver: self.driver,
            target,
        })
    }
}

/// Borrowed active credit with infallible reads and driver-bound identity.
#[derive(Clone, Copy)]
pub struct Slot<'a, 'd> {
    entry: &'d Entry<Wake>,
    active: &'a mem::Lease<Storage<'d>>,
}

impl<'a, 'd> Slot<'a, 'd> {
    pub fn get(
        active: &'a mem::Lease<Storage<'d>>,
        index: indices::SlotIndex,
    ) -> Result<Self, error::Index> {
        Ok(Self {
            entry: storage::select(active.item(), index)?,
            active,
        })
    }

    pub fn project(
        live: depot::raw::Proof<(&'a mem::Lease<Storage<'d>>, usize), Initialized<()>>,
    ) -> Self {
        let (active, entry) = live.portion();
        Self { entry, active }
    }

    pub(in crate::driver) fn iter(
        active: &'a mem::Lease<Storage<'d>>,
    ) -> impl Iterator<Item = Self> {
        active
            .item()
            .as_slice()
            .iter()
            .map(move |entry| Self { entry, active })
    }

    pub(in crate::driver) fn detach(self) {
        self.entry.detach();
    }

    /// Captures a checked generation for control that may outlive the storage.
    pub fn control(self) -> Control<'d> {
        Control {
            key: storage::Key::new(self.entry, self.active.item(), self.active.sink().context),
            driver: self.active.sink().driver,
        }
    }

    pub fn arm<ID: route::Tag>(
        self,
        target: route::Operation<'d, ID>,
        ready: ready::Target<'d>,
    ) -> Result<Pending<'d, ID>, error::Arm> {
        let sink = self.active.sink();
        let lease = self.entry.arm(
            &self.active.item().header().value,
            sink.context,
            ready.key().raw(),
        )?;
        Ok(Pending {
            lease,
            driver: sink.driver,
            target,
        })
    }

    pub fn is_active(self) -> bool {
        self.entry.is_active()
    }

    /// Whether an outstanding lease still owns this slot's receive resource.
    pub fn is_held(self) -> bool {
        self.entry.is_held()
    }

    pub fn take(self) -> Take {
        match self.entry.take() {
            Some(wake) => Take::Ready(wake),
            None => Take::Idle,
        }
    }
}

const _: () = {
    assert!(size_of::<ready::Key<'_>>() == size_of::<ready::Stored>());
    assert!(align_of::<ready::Key<'_>>() == align_of::<ready::Stored>());
    assert!(size_of::<Wake>() == size_of::<u8>());
    assert!(size_of::<Take>() == size_of::<u8>());
    assert!(size_of::<error::Arm>() == 3 * size_of::<usize>());
    assert!(size_of::<Slot<'static, 'static>>() == 2 * size_of::<usize>());
    assert!(size_of::<route::Operation<'static, route::KeyTag<0>>>() == 2 * size_of::<usize>());
    assert!(size_of::<Control<'static>>() == 4 * size_of::<usize>());
    assert!(size_of::<Id<'static, route::KeyTag<0>>>() == 2 * size_of::<usize>());
    assert!(size_of::<mem::Lease<Storage<'static>>>() == 3 * size_of::<usize>());
    assert!(size_of::<Pending<'static, route::KeyTag<0>>>() == 6 * size_of::<usize>());
    assert!(
        size_of::<Held<'static, route::KeyTag<0>>>()
            == size_of::<Pending<'static, route::KeyTag<0>>>()
    );
    assert!(size_of::<Return<'static>>() == 4 * size_of::<usize>());
    assert!(size_of::<Option<Return<'static>>>() == size_of::<Return<'static>>());
};

/// Terminal receive credit retained by its returned resource.
#[must_use = "dropping a return credit schedules its resource owner"]
#[repr(transparent)]
pub struct Return<'d> {
    lease: mem::Lease<Notify<'d>, lease::Open>,
}

struct Notify<'d> {
    driver: driver::Invariant<'d>,
}

impl<'d> Return<'d> {
    fn new(
        lease: storage::Lease<'d, ready::Stored, Wake, ready::Arena>,
        driver: driver::Invariant<'d>,
    ) -> Self {
        Self {
            lease: mem::Lease::open(Notify { driver }, lease),
        }
    }

    fn cancel(self) {
        let (_, lease) = self.lease.into_parts();
        drop(lease);
    }

    fn retry(self) {
        let (notify, lease) = self.lease.into_parts();
        notify.release(lease, Wake::Retry, Wake::StaleRetry);
    }
}

impl<'d> Notify<'d> {
    fn release(
        self,
        lease: storage::Lease<'d, ready::Stored, Wake, ready::Arena>,
        wake: Wake,
        stale: Wake,
    ) {
        if let Some(lease) = lease.complete() {
            let key = ready::Key::from_stored(lease.target, self.driver);
            let signal = match lease.context.try_wake(key) {
                Ok(()) => wake,
                Err(ready::Stale) => stale,
            };
            lease.entry.state.set(storage::State::Ready(signal));
        }
    }
}

impl<'d> mem::Return for Notify<'d> {
    type Item = storage::Lease<'d, ready::Stored, Wake, ready::Arena>;

    fn return_item(self, lease: Self::Item) {
        self.release(lease, Wake::Returned, Wake::StaleReturned);
    }
}
