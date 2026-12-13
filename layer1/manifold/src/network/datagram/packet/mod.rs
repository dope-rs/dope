use std::cell;

use crate::network::datagram::Native;
use dope_core::io::datagram;
use o3::buffer::{self, bytes::bounded, resident, storage::provided, write::consume};
use provided::{Frozen as _, account};

mod backlog;
pub use backlog::Backlog;

pub struct Dispatch(pub(super) ());

type View<'turn, 'd, T> = provided::raw::Turn<'turn, 'd, T, Dispatch>;
type Head<'a, 'turn, 'd, T> =
    provided::raw::Turn<'turn, 'd, T, Dispatch, &'a mut View<'turn, 'd, ()>>;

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

type Prefix<'a, 'd, P> = provided::raw::Slice<
    &'a mut [u8],
    &'a provided::raw::Owner<'d, provided::raw::Paid<P>, cell::Cell<u32>>,
>;

impl<'d, T: provided::Frozen<'d>> Backing for View<'_, 'd, T> {
    type Storage = T;

    fn backing(&self) -> &Self::Storage {
        self.get(Dispatch(()))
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

impl<T: buffer::Residency> Backing for Head<'_, '_, '_, T> {
    type Storage = T;

    fn backing(&self) -> &Self::Storage {
        self.get(Dispatch(()))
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
    assert!(size_of::<View<'static, 'static, Mutable<'static>>>() == 3 * word);
    assert!(size_of::<View<'static, 'static, crate::Shared<'static, Paid>>>() == 3 * word);
    assert!(size_of::<View<'static, 'static, Frozen<'static>>>() == 3 * word);
    assert!(size_of::<Cut<'static>>() == 3 * word);
    assert!(
        size_of::<Head<'static, 'static, 'static, bounded::Value<Frozen<'static>>>>() == 3 * word
    );
    assert!(size_of::<Result<Cut<'static>, consume::Error>>() == size_of::<Cut<'static>>());
    assert!(size_of::<Retainer<'static, ()>>() == word);
    assert!(size_of::<Cause>() == 3 * word);
    assert!(size_of::<Option<Cause>>() == size_of::<Cause>());
};
