use o3::{
    buffer::storage::provided::native,
    mem::slot::{self, Fork},
};
use std::mem::MaybeUninit;

use crate::{
    engine::{Install, Port, Rejected, ring::config::Build, shutdown},
    io::{
        Close,
        reactor::{complete, submit::Target},
        socket::{Prepare, route},
    },
    memory::{self, buffer},
};

type Setup<S, T, L, Q> = Recovery<<S as Native>::Kept<T, L>, <S as Native>::Freed<T, L>, Q>;

type Opened<'p, S, T, L, Q> = Result<
    (
        <S as Native>::Ring<T, L>,
        <S as Native>::Pool<L>,
        slot::Vacant<'p, Q>,
    ),
    Rejected<
        'p,
        <S as Native>::Refuse<T, L>,
        (<S as Native>::Removed, <S as Native>::Slot),
        <S as Native>::Kept<T, L>,
        <S as Native>::Freed<T, L>,
    >,
>;

/// Backing for the one recovery owner a native construction can return.
#[repr(transparent)]
pub struct Recovery<C, R, Q = ()>(MaybeUninit<Fork<C, Fork<R, Q>>>);

impl<C, R, Q> Default for Recovery<C, R, Q> {
    fn default() -> Self {
        Self(MaybeUninit::uninit())
    }
}

impl<C, R, Q> Recovery<C, R, Q> {
    pub fn ready(&mut self) -> slot::Vacant<'_, Q> {
        slot::Vacant::new(&mut self.0).after::<(), Q>()
    }

    pub fn cleanup_slot(&mut self) -> slot::Vacant<'_, C> {
        slot::Vacant::new(&mut self.0).after::<(), C>()
    }

    pub fn cleanup<P, D>(&mut self, state: C) -> Rejected<'_, P, D, C, R> {
        Rejected::Cleanup(self.cleanup_slot().insert(state))
    }

    pub fn release<P, D>(&mut self, state: R) -> Rejected<'_, P, D, C, R> {
        Rejected::Release(
            slot::Vacant::new(&mut self.0)
                .after::<(), R>()
                .insert(state),
        )
    }
}

pub trait Native: Prepare + route::Source {
    const SYNC_CLOSE: bool;

    type Ring<T: complete::Token, L: buffer::Receive>: Port<T, Slot = Self::Slot, Error = Self::Poll>
        + Install<Self::Slot, Self::Handle, Error = Self::Update>
        + for<'a> Install<Self::Slot, Self::Lease<'a>, Error = Self::Update>
        + Close;
    type Slot: Target;
    type Poll;
    type Update;
    type Pool<L: buffer::Receive>: memory::Context<Layout = L> + native::raw::Context;
    type Refuse<T: complete::Token, L: buffer::Canary>: Copy;
    type Removed: Copy;
    type Kept<T: complete::Token, L: buffer::Canary>: memory::Cleanup<Self::Refuse<T, L>>;
    type Freed<T: complete::Token, L: buffer::Canary>: memory::Cleanup<(Self::Removed, Self::Slot)>;
    type Stopped<T: complete::Token, L: buffer::Receive, S>: shutdown::Cleanup;

    /// # Safety
    /// Retain the returned buffer context alongside the backend until native
    /// quiescence and destruction, including every returned partial cleanup owner.
    unsafe fn try_new<'p, T, L, Q>(
        config: Build<L>,
        recovery: &'p mut Setup<Self, T, L, Q>,
    ) -> Opened<'p, Self, T, L, Q>
    where
        T: complete::Token,
        L: buffer::Canary;

    fn try_stop<T: complete::Token, L: buffer::Receive, S>(
        ring: Self::Ring<T, L>,
        context: Self::Pool<L>,
        keep: Box<[S]>,
    ) -> Result<(), Self::Stopped<T, L, S>>;

    /// # Safety
    /// The joined worker must be this slot's sole issuer. Keep its original ring,
    /// context and tuning storage together until all user-address loans have ended.
    unsafe fn try_end<T: complete::Token, L: buffer::Receive, S>(
        ring: Self::Ring<T, L>,
        context: Self::Pool<L>,
        keep: Box<[S]>,
        _: crate::thread::raw::Ended,
    ) -> Result<(), Self::Stopped<T, L, S>> {
        Self::try_stop(ring, context, keep)
    }
}
