//! Provided-buffer exhaustion contracts.

use std::{marker, task::Poll};

pub use attempt::Attempt;
use dope_sys::{
    engine::admit,
    io::reactor::event::{Entry, Item, kind::Recv},
    table::{permit, permit::Queue},
};
use o3::{base::num::bounded, depot};

use crate::{
    Backend, driver,
    driver::{retained::flight::Complete, route, schedule::ready},
    io::event::Member,
};

mod attempt;
pub mod credit;

/// Receive-message frame capacity retained by a failed driver probe.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(transparent)]
pub struct Capacity(bounded::U64<0, { u64::MAX }>);

/// Exact receive-message frame length retained by a failed driver probe.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(transparent)]
pub struct Length(bounded::U64<0, { u64::MAX }>);

impl From<bounded::U64<0, { u64::MAX }>> for Capacity {
    fn from(value: bounded::U64<0, { u64::MAX }>) -> Self {
        Self(value)
    }
}

impl From<bounded::U64<0, { u64::MAX }>> for Length {
    fn from(value: bounded::U64<0, { u64::MAX }>) -> Self {
        Self(value)
    }
}

/// Exact out-of-range provided-buffer selection observed from a backend.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
#[repr(transparent)]
pub struct Selection<E = SelectionError>(E);

type SelectionError = <Backend as admit::Native>::Selection;

impl<E> From<E> for Selection<E> {
    fn from(value: E) -> Self {
        Self(value)
    }
}

/// Exact ready key owned by provided-buffer receive authority.
#[repr(transparent)]
pub(crate) struct Proof(ready::Stored);

impl Proof {
    pub(in crate::driver) const fn new(key: ready::Stored) -> Self {
        Self(key)
    }

    pub(in crate::driver) const fn key(&self) -> ready::Stored {
        self.0
    }

    pub(crate) fn release(
        permit: &<crate::Permits as Queue>::Capability,
        store: &crate::Permits,
        driver: driver::Reference<'_>,
    ) {
        while let Some((index, key)) = store.grant_one(permit) {
            let stale = match driver.ready().arena().try_receive(Self::new(key)) {
                Ok(()) => continue,
                Err(stale) => stale.key(),
            };
            let _ = store.take(permit, index, stale);
        }
    }
}

/// Driver-branded proof of one terminal provided-buffer exhaustion.
/// Retains the driver's invariant lifetime and thread confinement without storage.
#[repr(transparent)]
pub struct Exhausted<'d> {
    driver: marker::PhantomData<driver::Reference<'d>>,
}

/// Exact ready-target registration for provided-buffer exhaustion.
#[must_use = "a receive registration must be polled, cancelled, or retired"]
#[repr(transparent)]
pub struct Registration<'d> {
    target: ready::Target<'d>,
    permit: <crate::Permits as Queue>::Capability,
}

/// A registration no longer names the live receive target that created it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Stale;

/// The selected backend does not provide receive registrations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Absent;

impl<'d> Exhausted<'d> {
    pub(crate) const fn from_driver(_driver: driver::Reference<'d>) -> Self {
        Self {
            driver: marker::PhantomData,
        }
    }
}

impl<'d, S: route::Selection> Member<'_, 'd, Entry<Complete<'d>, Recv, Item<Exhausted<'d>>>, S> {
    pub fn register(self, reg: Registration<'d>) -> Result<Poll<Attempt<'d>>, (Self, Stale)> {
        match reg.arm() {
            Ok(attempt) => {
                drop(self.into_slot());
                Ok(attempt)
            }
            Err(stale) => Err((self, stale)),
        }
    }
}

impl<'d, P> Registration<'d>
where
    crate::Permits: Queue<Capability = P>,
{
    /// Acquires provided-buffer receive authority for this target.
    pub fn try_acquire(target: ready::Target<'d>) -> Result<Self, Absent> {
        let permit = crate::Permits::try_acquire().map_err(|permit::Absent| Absent)?;
        Ok(Self { target, permit })
    }

    /// Retires a registration when the selected backend provides one.
    pub fn clear(target: ready::Target<'d>) {
        let reg = match Self::try_acquire(target) {
            Ok(reg) => reg,
            Err(Absent) => return,
        };
        reg.retire();
    }

    /// Registers exhaustion before permitting one optimistic retry.
    pub fn exhausted(
        self,
        proof: Exhausted<'d>,
    ) -> Result<Poll<Attempt<'d>>, (Exhausted<'d>, Stale)> {
        self.arm().map_err(|stale| (proof, stale))
    }

    fn arm(self) -> Result<Poll<Attempt<'d>>, Stale> {
        let Self { target, permit } = self;
        let (driver, key) = target.receive();
        if !Self::is_live(driver, key) {
            return Err(Stale);
        }
        let store = driver.exhausted();
        match store.try_arm(&permit, Index::from_key(key), key) {
            Ok(()) => Ok(Poll::Ready(Attempt::new(permit, driver))),
            Err(key) => Self::take(permit, store, driver, key),
        }
    }

    /// Observes the exact central registration after its target was woken.
    /// Stale targets discard any leftover grant before reporting staleness.
    pub fn resume(self) -> Result<Poll<Attempt<'d>>, Stale> {
        let Self { target, permit } = self;
        let (driver, key) = target.receive();
        let store = driver.exhausted();
        if !Self::is_live(driver, key) {
            return match Self::cancel_inner(&permit, store, key) {
                Ok(()) | Err(Stale) => Err(Stale),
            };
        }
        Self::take(permit, store, driver, key)
    }

    /// Cancels this exact registration and discards an unconsumed grant.
    pub fn cancel(self) -> Result<(), Stale> {
        let Self { target, permit } = self;
        let (driver, key) = target.receive();
        Self::cancel_inner(&permit, driver.exhausted(), key)
    }

    /// Retires this registration, discarding a matching unconsumed grant.
    /// A stale registration has no matching grant to retire.
    pub fn retire(self) {
        match self.cancel() {
            Ok(()) | Err(Stale) => {}
        }
    }

    fn is_live(driver: driver::Reference<'_>, key: ready::Stored) -> bool {
        driver.ready().arena().is_dispatch(Proof::new(key))
    }

    fn take(
        permit: P,
        store: &'d crate::Permits,
        driver: driver::Reference<'d>,
        key: ready::Stored,
    ) -> Result<Poll<Attempt<'d>>, Stale> {
        match store.take(&permit, Index::from_key(key), key) {
            permit::State::Waiting => Ok(Poll::Pending),
            permit::State::Granted(_) => Ok(Poll::Ready(Attempt::new(permit, driver))),
            permit::State::Gone | permit::State::Stale => Err(Stale),
        }
    }

    fn cancel_inner(permit: &P, store: &crate::Permits, key: ready::Stored) -> Result<(), Stale> {
        match store.cancel(permit, Index::from_key(key), key) {
            permit::State::Gone | permit::State::Waiting | permit::State::Granted(_) => Ok(()),
            permit::State::Stale => Err(Stale),
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Selection>() == std::mem::size_of::<SelectionError>());
    assert!(std::mem::align_of::<Selection>() == std::mem::align_of::<SelectionError>());
    assert!(std::mem::size_of::<Proof>() == std::mem::size_of::<ready::Stored>());
    assert!(std::mem::align_of::<Proof>() == std::mem::align_of::<ready::Stored>());
    assert!(std::mem::size_of::<Exhausted<'static>>() == 0);
    assert!(std::mem::align_of::<Exhausted<'static>>() == 1);
    assert!(std::mem::size_of::<<crate::Permits as Queue>::Capability>() == 0);
    assert!(std::mem::size_of::<permit::Absent>() == 0);
    assert!(std::mem::size_of::<Absent>() == 0);
    assert!(std::mem::size_of::<Registration<'static>>() == 2 * std::mem::size_of::<usize>());
    assert!(
        std::mem::size_of::<Registration<'static>>()
            == std::mem::size_of::<ready::Target<'static>>()
    );
    assert!(
        std::mem::align_of::<Registration<'static>>()
            == std::mem::align_of::<ready::Target<'static>>()
    );
};

/// Compact receive-permit position retaining its ready-arena domain.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Index(u32);

impl Index {
    fn from_key(key: ready::Stored) -> Self {
        Self(key.dense().raw())
    }
}

// SAFETY: receive indices are the complete zero-based u32 ready domain;
// scalar conversions are deterministic and cannot panic or reenter storage.
unsafe impl depot::raw::Compact for Index {
    const MAX: u32 = u32::MAX - 1;

    fn into_raw(self) -> u32 {
        self.0
    }

    unsafe fn from_raw(raw: u32) -> Self {
        Self(raw)
    }
}
