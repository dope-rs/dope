use std::num::NonZero;

use o3::buffer::resident::{
    self,
    staging::{Buf, reserve},
};

use crate::client::session::codec::staging::{Bound, Limit};

/// Exact incremental staging selected by the codec's storage policy.
pub trait Buffer<'d>: Sized + Unpin {
    type Payer: resident::Payer;
    type Staged: Copy + Unpin;

    fn limit(&self) -> Limit;
    fn try_reserve(
        &mut self,
        target: Option<NonZero<usize>>,
    ) -> Result<Self::Staged, reserve::Error>;
    fn staged(&self, proof: &Self::Staged) -> &Buf<'d, Self::Payer>;
    fn staged_mut(&mut self, proof: &Self::Staged) -> &mut Buf<'d, Self::Payer>;
    /// Borrows incremental storage only when this mode owns a buffer.
    fn buffered(&mut self) -> Option<&mut Buf<'d, Self::Payer>>;
}

impl<'d, P: resident::Payer> Buffer<'d> for Buf<'d, P> {
    type Payer = P;
    type Staged = ();

    fn limit(&self) -> Limit {
        Limit(Bound::Buffered(self.plan().ceiling()))
    }

    fn try_reserve(&mut self, target: Option<NonZero<usize>>) -> Result<(), reserve::Error> {
        match target {
            Some(target) => Buf::try_reserve(self, target.get()),
            None => Buf::try_grow(self),
        }
    }

    fn staged(&self, _: &()) -> &Self {
        self
    }

    fn staged_mut(&mut self, _: &()) -> &mut Self {
        self
    }

    fn buffered(&mut self) -> Option<&mut Self> {
        Some(self)
    }
}
