use crate::network::{
    Setup,
    conn::setup::Owned,
    listener::writer::memory::{self, Flight},
};
use dope_net::link::egress::data::{self, position};
use o3::{
    alloc::{self, array},
    base::Either,
    depot::{
        arena::pool::{
            self,
            recycle::{self, Store},
        },
        capacity,
    },
    mem,
};
use std::{cell::UnsafeCell, num::NonZero, ops::ControlFlow, ptr::NonNull};

type Storage<N, T> = Either<<N as Backing>::Slots<T>, Store<T>>;

pub(in crate::network::listener) struct Full<'s, T, N: Backing>(N::Grant<&'s recycle::Header<T>>);

impl<'s, T: Default, N: Backing> Full<'s, T, N> {
    pub(super) fn new(slots: &'s N::Slots<T>) -> Self {
        Self(N::grant::<T>(slots))
    }
}

impl<B, K: Copy, P: position::State, N: Backing> Full<'_, UnsafeCell<Flight<B, K, P>>, N> {
    /// # Safety
    /// The original row is held exclusively. `VACANT` means its recyclable home is empty.
    pub(in crate::network::listener) unsafe fn bind<'a, 'd, const VACANT: bool>(
        self,
        home: &'a mut mem::raw::Storage<memory::raw::DirectSlot<'d, B, K>>,
    ) -> mem::raw::Occupied<'a, memory::raw::DirectSlot<'d, B, K>>
    where
        B: data::raw::Payload<'d, Position = P>,
    {
        let Some(&pool) = self.0.as_ref().first() else {
            // SAFETY: the fixed slot was installed when this row was accepted.
            return unsafe { home.occupy() };
        };
        let vacancy = if VACANT {
            // SAFETY: eager admission already established this row's vacancy.
            unsafe { home.vacancy() }
        } else {
            match home.entry() {
                ControlFlow::Break(slot) => return slot,
                ControlFlow::Continue(vacancy) => vacancy,
            }
        };
        // SAFETY: the other rows own at most one slot each and this exclusive row is vacant.
        let slot = unsafe { pool::raw::Unique::take(pool) };
        vacancy.insert(memory::raw::DirectSlot {
            home: slot.into_raw().cast(),
        })
    }
}

pub trait Backing: Sized {
    type Slots<T: Default>;
    type Grant<T>: AsRef<[T]>;
    const RECYCLED: bool;

    fn provision<T: Default>(
        count: Option<NonZero<u32>>,
        lanes: capacity::Count,
    ) -> Result<Option<Storage<Self, T>>, alloc::Error> {
        let Some(count) = count else { return Ok(None) };
        let count = capacity::Count::new(count.get());
        Ok(Some(if count == lanes {
            Self::full(count)?
        } else {
            Either::Right(Store::try_new(count)?)
        }))
    }

    fn full<T: Default>(count: capacity::Count) -> Result<Storage<Self, T>, alloc::Error>;

    /// # Safety
    /// The vacant connection index lies within this listener's full extent.
    unsafe fn home<T: Default>(_: &Self::Slots<T>, _: usize) -> Option<NonNull<T>> {
        None
    }

    fn grant<T: Default>(slots: &Self::Slots<T>) -> Self::Grant<&recycle::Header<T>>;
}

impl Backing for Setup<'_> {
    type Slots<T: Default> = array::raw::Block<T, capacity::Count>;
    type Grant<T> = [T; 0];
    const RECYCLED: bool = false;

    fn full<T: Default>(count: capacity::Count) -> Result<Storage<Self, T>, alloc::Error> {
        Ok(Either::Left(
            array::raw::Block::try_new(count, ())?.repeat_with(T::default),
        ))
    }

    unsafe fn home<T: Default>(slots: &Self::Slots<T>, index: usize) -> Option<NonNull<T>> {
        Some(NonNull::from(unsafe { slots.get_unchecked(index) }))
    }

    fn grant<T: Default>(_: &Self::Slots<T>) -> Self::Grant<&recycle::Header<T>> {
        []
    }
}

impl Backing for Owned<'_> {
    type Slots<T: Default> = Store<T>;
    type Grant<T> = [T; 1];
    const RECYCLED: bool = true;

    fn full<T: Default>(count: capacity::Count) -> Result<Storage<Self, T>, alloc::Error> {
        Ok(Either::Left(Store::try_new(count)?))
    }

    fn grant<T: Default>(slots: &Self::Slots<T>) -> Self::Grant<&recycle::Header<T>> {
        [slots.vacancies()]
    }
}
