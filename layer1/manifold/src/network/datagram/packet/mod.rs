use std::{cell, marker, num::NonZero};

use crate::network::datagram::{Billed, Native};
use dope_core::io::datagram;
use o3::{
    base::marker::ThreadBound,
    buffer::{self, bytes::bounded, resident, storage::provided, write::consume},
};
use provided::{Frozen as _, account};

mod backlog;
pub use backlog::Backlog;

#[repr(transparent)]
pub struct Packet<'turn, 'd, T> {
    pub(super) view: T,
    turn: marker::PhantomData<(cell::Cell<&'turn ()>, &'d (), ThreadBound)>,
}

/// A removed prefix borrowing the original packet and its turn.
#[repr(transparent)]
pub struct Head<'a, 'turn, 'd, T> {
    view: T,
    turn: marker::PhantomData<&'a mut Packet<'turn, 'd, ()>>,
}

pub trait Backing {
    type Storage: buffer::Residency + ?Sized;

    fn backing(&self) -> &Self::Storage;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Cause {
    Disabled,
    Account(account::Cause),
}

#[repr(transparent)]
pub struct Retainer<'d, P: resident::Payer> {
    budget: Option<resident::Budget<'d, P>>,
}

impl<'d, P: resident::Payer> Packet<'_, 'd, Billed<'d, P>> {
    pub(super) fn new(view: Billed<'d, P>) -> Self {
        Self {
            view,
            turn: marker::PhantomData,
        }
    }

    pub(super) fn into_lease(self) -> Billed<'d, P> {
        self.view
    }
}

type Prefix<'a, 'd, P> = provided::raw::Slice<
    &'a mut [u8],
    &'a provided::raw::Owner<'d, provided::raw::Paid<P>, cell::Cell<u32>>,
>;

impl<'a, 'd, P: resident::Payer> Packet<'a, 'd, Prefix<'a, 'd, P>> {
    /// Binds a provided segment to the original owner's borrow and driver.
    pub fn from_prefix(prefix: Prefix<'a, 'd, P>) -> Self {
        Self {
            view: prefix,
            turn: marker::PhantomData,
        }
    }
}

impl<'turn, 'd, T: provided::Mutable<'d>> Packet<'turn, 'd, T> {
    pub fn len(&self) -> usize {
        self.view.as_ref().len()
    }

    pub fn is_empty(&self) -> bool {
        self.view.as_ref().is_empty()
    }

    pub fn try_take(
        &mut self,
        amount: NonZero<usize>,
    ) -> Result<Head<'_, 'turn, 'd, T::Prefix<'_>>, consume::Error> {
        let view = self.view.try_take(amount)?;
        Ok(Head {
            view,
            turn: marker::PhantomData,
        })
    }
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for Packet<'_, '_, T> {
    fn as_ref(&self) -> &[u8] {
        self.view.as_ref()
    }
}

impl<T: AsMut<[u8]>> AsMut<[u8]> for Packet<'_, '_, T> {
    fn as_mut(&mut self) -> &mut [u8] {
        self.view.as_mut()
    }
}

impl<'d, T: provided::Frozen<'d>> Backing for Packet<'_, 'd, T> {
    type Storage = T;

    fn backing(&self) -> &Self::Storage {
        &self.view
    }
}

// SAFETY: shared access forwards the unchanged source retained by this packet.
unsafe impl<T: buffer::raw::Source> buffer::raw::Source for Packet<'_, '_, T> {}

// SAFETY: AsMut forwards the same mutable descriptor and performs no writes.
unsafe impl<T: buffer::raw::Mutable> buffer::raw::Mutable for Packet<'_, '_, T> {}

// SAFETY: the view's Freeze contract preserves bytes and ownership; the turn is moved unchanged.
unsafe impl<'a, 'd, T: provided::Mutable<'d>> buffer::raw::Freeze for Packet<'a, 'd, T> {
    type Output = Packet<'a, 'd, T::Output>;

    fn freeze(self) -> Self::Output {
        let Packet { view, turn } = self;
        Packet {
            view: view.freeze(),
            turn,
        }
    }
}

impl<P: resident::Payer> Clone for Retainer<'_, P> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<P: resident::Payer> Copy for Retainer<'_, P> {}

impl<'d, P: resident::Payer> Retainer<'d, P> {
    pub(super) const fn new(budget: Option<resident::Budget<'d, P>>) -> Self {
        Self { budget }
    }

    pub fn residency(&self) -> Option<datagram::Residency> {
        Some(datagram::Residency::from(&self.budget?.any()))
    }

    /// Binds an external packet provider to one driver-branded budget.
    pub fn from_budget(budget: resident::Budget<'d, P>) -> Self {
        Self {
            budget: Some(budget),
        }
    }

    pub fn try_retain<S: Backing>(
        &self,
        packet: &S,
    ) -> Result<<S::Storage as provided::Frozen<'d>>::Account, Cause>
    where
        S::Storage: provided::Frozen<'d, Payer = P>,
    {
        let Some(budget) = self.budget else {
            return Err(Cause::Disabled);
        };
        packet.backing().try_account(budget).map_err(Cause::Account)
    }
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for Head<'_, '_, '_, T> {
    fn as_ref(&self) -> &[u8] {
        self.view.as_ref()
    }
}

impl<T: AsMut<[u8]>> AsMut<[u8]> for Head<'_, '_, '_, T> {
    fn as_mut(&mut self) -> &mut [u8] {
        self.view.as_mut()
    }
}

impl<T: buffer::Residency> Backing for Head<'_, '_, '_, T> {
    type Storage = T;

    fn backing(&self) -> &Self::Storage {
        &self.view
    }
}

const _: () = {
    type Paid = provided::raw::Paid<()>;
    type Mutable<'a> = Prefix<'a, 'a, ()>;
    type Frozen<'a> =
        provided::raw::Slice<&'a [u8], &'a provided::raw::Owner<'a, Paid, cell::Cell<u32>>>;
    type Cut<'a> = Head<'a, 'a, 'a, bounded::Value<Mutable<'a>>>;
    let word = size_of::<usize>();
    assert!(size_of::<Native<'static, 'static, ()>>() == 3 * word);
    assert!(size_of::<Packet<'static, 'static, Mutable<'static>>>() == 3 * word);
    assert!(size_of::<Packet<'static, 'static, crate::Shared<'static, Paid>>>() == 3 * word);
    assert!(size_of::<Packet<'static, 'static, Frozen<'static>>>() == 3 * word);
    assert!(size_of::<Cut<'static>>() == 3 * word);
    assert!(
        size_of::<Head<'static, 'static, 'static, bounded::Value<Frozen<'static>>>>() == 3 * word
    );
    assert!(size_of::<Result<Cut<'static>, consume::Error>>() == size_of::<Cut<'static>>());
    assert!(size_of::<Retainer<'static, ()>>() == word);
    assert!(size_of::<Cause>() == 3 * word);
    assert!(size_of::<Option<Cause>>() == size_of::<Cause>());
};

// SAFETY: shared access forwards the unchanged source retained by this prefix.
unsafe impl<T: buffer::raw::Source> buffer::raw::Source for Head<'_, '_, '_, T> {}

// SAFETY: AsMut forwards the same mutable descriptor and performs no writes.
unsafe impl<T: buffer::raw::Mutable> buffer::raw::Mutable for Head<'_, '_, '_, T> {}

// SAFETY: the view's Freeze contract preserves bytes and ownership; the head retains its turn borrow.
unsafe impl<'a, 'turn, 'd, T: provided::Mutable<'d>> buffer::raw::Freeze
    for Head<'a, 'turn, 'd, T>
{
    type Output = Head<'a, 'turn, 'd, T::Output>;

    fn freeze(self) -> Self::Output {
        let Head { view, turn } = self;
        Head {
            view: view.freeze(),
            turn,
        }
    }
}
