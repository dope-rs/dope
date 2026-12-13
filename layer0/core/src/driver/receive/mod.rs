//! Provided-buffer exhaustion contracts.

use std::{marker, num::NonZero, task::Poll};

pub use attempt::Attempt;
use dope_sys::{
    io::reactor::event::kind::Recv,
    table::{permit, permit::Queue},
};
use o3::depot::queue::{links::Index, resident::fifo::State};
use o3::{
    base::{
        marker::ThreadBound,
        num::{Epoch, bounded},
    },
    buffer::storage::provided::native,
};

use crate::{
    driver::{
        self, route,
        schedule::ready::{self, wake::stream},
    },
    io::event::Member,
    io::event::{Entry, Item},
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
pub struct Selection(native::raw::Index);

impl From<native::raw::Index> for Selection {
    fn from(value: native::raw::Index) -> Self {
        Self(value)
    }
}

pub(crate) fn release(driver: driver::Reference<'_>) {
    if let Ok(permit) = crate::Permits::try_acquire().as_ref() {
        let store = driver.exhausted();
        let arena = driver.ready().arena();
        while let Some((index, epoch)) = store.grant_one(permit) {
            if arena.wake_recv(index.position(), epoch).is_err() {
                let _ = store.take(permit, index, epoch);
            }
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
            driver.ready().arena().queue(index.position());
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
            index: index.stored().into(),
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
            index: index.into(),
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
    pub(crate) fn try_new(_driver: driver::Reference<'d>) -> Option<Self> {
        match crate::Permits::try_acquire() {
            Ok(_) => Some(Self {
                driver: marker::PhantomData,
            }),
            Err(permit::Absent) => None,
        }
    }
}

impl<'d, S: route::Selection> Member<'_, 'd, Entry<'d, Recv, Item<Exhausted<'d>>>, S> {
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
            Err(state) => Self::admit(permit, driver, state).ok_or(Stale),
        }
    }

    /// Observes the exact central registration after its target was woken.
    /// A stale target returns the exact disposition of its cancellation.
    pub fn resume(self) -> Result<Poll<Attempt<'d>>, State> {
        let Self { target, permit } = self;
        let Stamp {
            driver,
            index,
            epoch,
            live,
        } = target.stamp::<true>();
        let store = driver.exhausted();
        if !live {
            return Err(store.cancel(&permit, index, epoch));
        }
        let state = store.take(&permit, index, epoch);
        Self::admit(permit, driver, state).ok_or(state)
    }

    /// Cancels this exact registration and discards an unconsumed grant.
    pub fn cancel(self) -> Result<(), Stale> {
        match self.retire() {
            State::Gone | State::Waiting | State::Granted => Ok(()),
            State::Stale => Err(Stale),
        }
    }

    /// Retires this registration, discarding a matching unconsumed grant.
    /// A stale registration has no matching grant to retire.
    pub fn retire(self) -> State {
        let stamp = self.target.stamp::<false>();
        stamp
            .driver
            .exhausted()
            .cancel(&self.permit, stamp.index, stamp.epoch)
    }

    fn admit(permit: P, driver: driver::Reference<'d>, state: State) -> Option<Poll<Attempt<'d>>> {
        match state {
            State::Waiting => Some(Poll::Pending),
            State::Granted => Some(Poll::Ready(Attempt::new(permit, driver))),
            State::Gone | State::Stale => None,
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Selection>() == std::mem::size_of::<native::raw::Index>());
    assert!(std::mem::align_of::<Selection>() == std::mem::align_of::<native::raw::Index>());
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
