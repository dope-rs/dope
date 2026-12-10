use std::{
    mem::{ManuallyDrop, MaybeUninit},
    time,
};

use o3::mem::{self, slot};

use crate::{
    engine::{Buffer, Rejected, Source, register},
    io::reactor::event,
    table::token::host,
};

type Rejection<'p, F, C, R> = Rejected<F, slot::Occupied<'p, C>, slot::Occupied<'p, R>>;

type Opened<'p, S, C, G, F> = Result<
    (
        <S as Source<C>>::Backend,
        <<S as Source<C>>::Backend as Buffer>::Context,
        <S as Create<C, G, F>>::Receive,
    ),
    Rejection<'p, F, <S as Create<C, G, F>>::Cleanup, <S as Create<C, G, F>>::Release>,
>;

/// Backing for the one recovery owner a native construction can return.
pub union Recovery<C, R> {
    cleanup: ManuallyDrop<MaybeUninit<C>>,
    release: ManuallyDrop<MaybeUninit<R>>,
}

impl<C, R> Default for Recovery<C, R> {
    fn default() -> Self {
        Self {
            cleanup: ManuallyDrop::new(MaybeUninit::uninit()),
        }
    }
}

impl<C, R> Recovery<C, R> {
    pub fn cleanup_slot(&mut self) -> slot::raw::Vacant<'_, C> {
        // SAFETY: this arm is uninitialized backing and the slot keeps the exclusive loan.
        slot::raw::Vacant::new(unsafe { &mut *self.cleanup })
    }

    pub fn release_slot(&mut self) -> slot::raw::Vacant<'_, R> {
        // SAFETY: this arm is uninitialized backing and the slot keeps the exclusive loan.
        slot::raw::Vacant::new(unsafe { &mut *self.release })
    }

    pub fn cleanup<F>(&mut self, state: C) -> Rejection<'_, F, C, R> {
        Rejected::Cleanup(self.cleanup_slot().insert(state))
    }

    pub fn release<F>(&mut self, state: R) -> Rejection<'_, F, C, R> {
        Rejected::Release(self.release_slot().insert(state))
    }
}

/// Arms a shutdown source owned outside the native engine.
pub trait Register {
    /// # Safety
    /// Retain the source's exact descriptor until engine quiescence or destruction,
    /// including when a submission is published before this method returns an error.
    unsafe fn register(&mut self, source: register::Source<'_>) -> Result<(), register::Error>;
}

/// Commits and waits while the host retains the registered operation owners.
pub trait Poll {
    type Context;
    type Error: Copy + Eq;

    /// # Safety
    /// Registered storage and kernel identities remain valid for this driver's flights.
    unsafe fn wait<'a, Tag>(
        &'a mut self,
        quota: mem::raw::Shared<'_, Tag>,
        timeout: Option<time::Duration>,
        busy: bool,
    ) -> Result<(), Self::Error>
    where
        Self::Context: 'a;
}

/// Creates the native runtime and its external receive owners in backend order.
pub trait Create<C, G, F>: Source<C> {
    type Receive;
    type Cleanup;
    type Release;

    /// # Safety
    /// Retain the returned buffer context alongside the backend until native
    /// quiescence and destruction, including every returned partial cleanup owner.
    unsafe fn try_new<'p>(
        config: &G,
        recovery: &'p mut Recovery<Self::Cleanup, Self::Release>,
    ) -> Opened<'p, Self, C, G, F>;
}

/// # Safety
/// Keep every returned part paired with this engine through native completion and reclamation.
pub unsafe trait Owner<'d, N, F, D>
where
    F: host::raw::Drain + 'd,
{
    type Report: event::Report<Event = F::Reported>;

    /// # Safety
    /// Keep the parts paired and end this loan before application I/O re-entry.
    unsafe fn parts(
        &mut self,
    ) -> (
        &mut N,
        &'d F,
        D,
        &mut Self::Report,
        &mut Option<register::Source<'d>>,
        &mut bool,
    );
}
