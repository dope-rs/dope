use std::num::NonZero;

use o3::buffer::{
    self,
    resident::staging::{Buf, reserve},
};

use crate::client::session::codec::staging::{Bound, Limit};

/// Exact incremental staging selected by the codec's storage policy.
pub trait Buffer<'d>: Sized + Unpin {
    type Staged: Copy + Unpin;
    type View<'input>: buffer::Read<'input>
    where
        'd: 'input,
        Self: 'input;

    fn limit(&self) -> Limit;
    fn try_reserve(
        &mut self,
        target: Option<NonZero<usize>>,
    ) -> Result<Self::Staged, reserve::Error>;
    fn staged(&self, proof: &Self::Staged) -> &Buf<'d>;
    fn staged_mut(&mut self, proof: &Self::Staged) -> &mut Buf<'d>;
    fn select<'input>(
        view: buffer::View<'input, Buf<'d>>,
        proof: &Self::Staged,
    ) -> Self::View<'input>
    where
        'd: 'input,
        Self: 'input;
    fn staged_view<'a, 'input>(view: &'a Self::View<'input>) -> &'a buffer::View<'input, Buf<'d>>
    where
        'd: 'input,
        Self: 'input;
    /// Borrows incremental storage only when this mode owns a buffer.
    fn buffered(&mut self) -> Option<&mut Buf<'d>>;
}

impl<'d> Buffer<'d> for Buf<'d> {
    type Staged = ();
    type View<'input>
        = buffer::View<'input, Self>
    where
        'd: 'input,
        Self: 'input;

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

    fn select<'input>(view: buffer::View<'input, Self>, _: &()) -> Self::View<'input>
    where
        'd: 'input,
        Self: 'input,
    {
        view
    }

    fn staged_view<'a, 'input>(view: &'a Self::View<'input>) -> &'a buffer::View<'input, Buf<'d>>
    where
        'd: 'input,
        Self: 'input,
    {
        view
    }

    fn buffered(&mut self) -> Option<&mut Buf<'d>> {
        Some(self)
    }
}
