use crate::{
    ask::part,
    several::{self, sealed::pinned},
    time,
};
use std::{array, iter, pin, task};

/// `N` operations of one type, answered as an iterator
#[pin_project::pin_project]
pub struct Row<F: part::Try, const N: usize> {
    #[pin]
    pieces: [several::Piece<F>; N],
    left: usize,
}

type Parts<T, const N: usize> = iter::Flatten<array::IntoIter<Option<T>, N>>;

impl<F: part::Try, const N: usize> Row<F, N> {
    pub(super) fn new(ops: [F; N]) -> Self {
        Self {
            pieces: ops.map(several::Piece::new),
            left: N,
        }
    }
}

impl<F: part::Try, const N: usize> part::Try for Row<F, N> {
    type Kind = F::Kind;
    type Part = Parts<F::Part, N>;
    type Good<'l> = Parts<F::Good<'l>, N>;
    type Owned = Parts<F::Owned, N>;
    type Bad = F::Bad;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<Self::Part, F::Bad>> {
        let mut this = self.project();
        for at in 0..N {
            if let Some(mut piece) = pinned::pick(this.pieces.as_mut(), at)
                && !piece.is_done()
                && let Some(part) = piece.as_mut().step(turn)?
            {
                piece.keep(Some(part));
                *this.left -= 1;
            }
        }
        if *this.left != 0 {
            return task::Poll::Pending;
        }
        let mut parts = [const { None }; N];
        for (at, part) in parts.iter_mut().enumerate() {
            let piece = pinned::pick(this.pieces.as_mut(), at);
            *part = piece.and_then(several::Piece::take);
        }
        task::Poll::Ready(Ok(parts.into_iter().flatten()))
    }

    fn lend<'l>(
        all: Self::Part,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Self::Good<'l>, F::Bad> {
        let mut parts = [const { None }; N];
        for (place, part) in parts.iter_mut().zip(all) {
            *place = Some(F::lend(part, turn, loan)?);
        }
        Ok(parts.into_iter().flatten())
    }

    fn to_owned(all: Self::Good<'_>) -> Result<Self::Owned, F::Bad> {
        let mut parts = [const { None }; N];
        for (place, good) in parts.iter_mut().zip(all) {
            *place = Some(F::to_owned(good)?);
        }
        Ok(parts.into_iter().flatten())
    }

    fn late(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> time::Late<F::Bad> {
        let mut this = self.project();
        let mut all = time::Late::Unsent;
        for at in 0..N {
            match pinned::pick(this.pieces.as_mut(), at).map(|piece| piece.late(turn)) {
                None | Some(time::Late::Unsent) => {}
                Some(time::Late::Sent) => all = time::Late::Sent,
                Some(told) => return told,
            }
        }
        all
    }

    fn is_kept(&self) -> bool {
        self.pieces.iter().any(several::Piece::is_kept)
    }
}
