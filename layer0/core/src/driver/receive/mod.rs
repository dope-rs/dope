//! Provided-buffer exhaustion contracts.

use std::{marker, num::NonZero, task::Poll};

pub use attempt::Attempt;
use dope_sys::{
    engine::admit,
    io::reactor::event::{Entry, Item, kind::Recv},
    table::{permit, permit::Queue},
};
use o3::{
    base::{
        marker::ThreadBound,
        num::{Epoch, bounded},
    },
    depot,
};

use crate::{
    Backend, driver,
    driver::{
        retained::flight::Complete,
        route,
        schedule::ready::{self, wake::stream},
    },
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

pub(in crate::driver) fn release(
    permit: &<crate::Permits as Queue>::Capability,
    store: &crate::Permits,
    driver: driver::Reference<'_>,
) {
    let arena = driver.ready().arena();
    while let Some((index, epoch)) = store.grant_one(permit) {
        if arena.wake_recv(index.0, epoch).is_err() {
            let _ = store.take(permit, index, epoch);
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
pub struct Registration<K> {
    target: K,
    permit: <crate::Permits as Queue>::Capability,
}

mod sealed;
pub(crate) use sealed::Sealed;

pub trait Target<'d>: Copy + Sealed {
    fn activate(self) {
        let Stamp {
            driver,
            index,
            live,
            ..
        } = self.stamp::<true>();
        if live {
            driver.ready().arena().queue(index.0);
        }
    }

    #[doc(hidden)]
    fn stamp<const CHECK: bool>(self) -> Stamp<'d>;
}

pub struct Stamp<'d> {
    driver: driver::Reference<'d>,
    index: Index,
    epoch: Epoch,
    live: bool,
}

impl<'d> Target<'d> for ready::Handle<'d> {
    fn stamp<const CHECK: bool>(self) -> Stamp<'d> {
        let (driver, id) = self.receiver();
        let index = id.index();
        let version = id.generation();
        Stamp {
            driver,
            index: Index(index.stored()),
            epoch: Epoch::new(
                NonZero::<u64>::MIN.saturating_add(u64::from(version.get())),
                ThreadBound::NEW,
            ),
            live: !CHECK
                || driver
                    .ready()
                    .arena()
                    .descriptors()
                    .can_activate(index, version),
        }
    }
}

impl<'d> Target<'d> for stream::Target<'d> {
    fn stamp<const CHECK: bool>(self) -> Stamp<'d> {
        let (driver, index, epoch) = self.parts();
        Stamp {
            driver,
            index: Index(index),
            epoch,
            live: !CHECK || self.is_live(),
        }
    }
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
    pub fn register(
        self,
        reg: Registration<impl Target<'d>>,
    ) -> Result<Poll<Attempt<'d>>, (Self, Stale)> {
        match reg.arm() {
            Ok(attempt) => {
                drop(self.into_slot());
                Ok(attempt)
            }
            Err(stale) => Err((self, stale)),
        }
    }
}

impl<'d, K: Target<'d>, P> Registration<K>
where
    crate::Permits: Queue<Capability = P>,
{
    /// Acquires provided-buffer receive authority for this target.
    pub fn try_acquire(target: K) -> Result<Self, Absent> {
        let permit = crate::Permits::try_acquire().map_err(|permit::Absent| Absent)?;
        Ok(Self { target, permit })
    }

    /// Retires a registration when the selected backend provides one.
    pub fn clear(target: K) {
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
        let Stamp {
            driver,
            index,
            epoch,
            live,
        } = target.stamp::<true>();
        if !live {
            return Err(Stale);
        }
        let store = driver.exhausted();
        match store.arm(&permit, index, epoch) {
            Ok(()) => Ok(Poll::Ready(Attempt::new(permit, driver))),
            Err(state) => Self::admit(permit, driver, state),
        }
    }

    /// Observes the exact central registration after its target was woken.
    /// Stale targets discard any leftover grant before reporting staleness.
    pub fn resume(self) -> Result<Poll<Attempt<'d>>, Stale> {
        let Self { target, permit } = self;
        let Stamp {
            driver,
            index,
            epoch,
            live,
        } = target.stamp::<true>();
        let store = driver.exhausted();
        if !live {
            let _ = store.cancel(&permit, index, epoch);
            return Err(Stale);
        }
        let state = store.take(&permit, index, epoch);
        Self::admit(permit, driver, state)
    }

    /// Cancels this exact registration and discards an unconsumed grant.
    pub fn cancel(self) -> Result<(), Stale> {
        let Self { target, permit } = self;
        let Stamp {
            driver,
            index,
            epoch,
            ..
        } = target.stamp::<false>();
        match driver.exhausted().cancel(&permit, index, epoch) {
            permit::State::Gone | permit::State::Waiting | permit::State::Granted => Ok(()),
            permit::State::Stale => Err(Stale),
        }
    }

    /// Retires this registration, discarding a matching unconsumed grant.
    /// A stale registration has no matching grant to retire.
    pub fn retire(self) {
        match self.cancel() {
            Ok(()) | Err(Stale) => {}
        }
    }

    fn admit(
        permit: P,
        driver: driver::Reference<'d>,
        state: permit::State,
    ) -> Result<Poll<Attempt<'d>>, Stale> {
        match state {
            permit::State::Waiting => Ok(Poll::Pending),
            permit::State::Granted => Ok(Poll::Ready(Attempt::new(permit, driver))),
            permit::State::Gone | permit::State::Stale => Err(Stale),
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Selection>() == std::mem::size_of::<SelectionError>());
    assert!(std::mem::align_of::<Selection>() == std::mem::align_of::<SelectionError>());
    assert!(std::mem::size_of::<Exhausted<'static>>() == 0);
    assert!(std::mem::align_of::<Exhausted<'static>>() == 1);
    assert!(std::mem::size_of::<<crate::Permits as Queue>::Capability>() == 0);
    assert!(std::mem::size_of::<permit::Absent>() == 0);
    assert!(std::mem::size_of::<Absent>() == 0);
    assert!(
        std::mem::size_of::<Registration<ready::Target<'static>>>()
            == 2 * std::mem::size_of::<usize>()
    );
    assert!(
        std::mem::size_of::<Registration<ready::Target<'static>>>()
            == std::mem::size_of::<ready::Target<'static>>()
    );
    assert!(
        std::mem::align_of::<Registration<ready::Target<'static>>>()
            == std::mem::align_of::<ready::Target<'static>>()
    );
};

/// Compact receive-permit position retaining its ready-arena domain.
#[derive(Clone, Copy)]
#[repr(transparent)]
pub struct Index(NonZero<u32>);

// SAFETY: receive indices are the complete zero-based u32 ready domain;
// scalar conversions are deterministic and cannot panic or reenter storage.
unsafe impl depot::raw::Compact for Index {
    const MAX: u32 = u32::MAX - 1;

    fn into_raw(self) -> u32 {
        self.0.get() - 1
    }

    unsafe fn from_raw(raw: u32) -> Self {
        Self(NonZero::<u32>::MIN.saturating_add(raw))
    }
}
