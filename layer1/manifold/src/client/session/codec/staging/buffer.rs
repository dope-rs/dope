use std::num::NonZero;

use o3::buffer::resident::staging::{Buf, reserve};

use crate::client::session::codec::staging::{Bound, Limit};

/// Exact incremental staging selected by the codec's storage policy.
pub trait Buffer<'d>: Sized + Unpin {
    type Staged: Copy + Unpin;

    fn limit(&self) -> Limit;
    fn try_reserve(
        &mut self,
        target: Option<NonZero<usize>>,
    ) -> Result<Self::Staged, reserve::Error>;
    fn staged(&self, proof: &Self::Staged) -> &Buf<'d>;
    fn staged_mut(&mut self, proof: &Self::Staged) -> &mut Buf<'d>;
    /// Borrows incremental storage only when this mode owns a buffer.
    fn buffered(&mut self) -> Option<&mut Buf<'d>>;
}

impl<'d> Buffer<'d> for Buf<'d> {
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

    fn staged(&self, _: &()) -> &Buf<'d> {
        self
    }

    fn staged_mut(&mut self, _: &()) -> &mut Buf<'d> {
        self
    }

    fn buffered(&mut self) -> Option<&mut Buf<'d>> {
        Some(self)
    }
}
