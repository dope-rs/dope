use crate::{ask::part, file::pipe};
use std::{borrow, pin, task};

/// what comes next
#[must_use = "a question does nothing unless it is awaited"]
pub struct Read<'a>(pub(super) &'a mut pipe::Come);

impl part::Try for Read<'_> {
    type Kind = part::Lends;
    type Part = pipe::piece::Piece;
    type Good<'l> = Option<borrow::Cow<'l, [u8]>>;
    type Owned = Option<Vec<u8>>;
    type Bad = pipe::Cut;

    fn step(
        self: pin::Pin<&mut Self>,
        turn: &mut crate::Turn<'_>,
    ) -> task::Poll<Result<pipe::piece::Piece, pipe::Cut>> {
        use crate::file::pipe::come::Side;
        match &mut self.get_mut().0.0 {
            Side::Line(line) => line.0.read(turn).map_ok(pipe::piece::Piece::Own),
            Side::Disk { comes, .. } => {
                use std::task::ready;
                let page = ready!(comes.step(turn))?;
                task::Poll::Ready(Ok(match page {
                    Some(page) => pipe::piece::Piece::Page(page),
                    None => pipe::piece::Piece::Own(None),
                }))
            }
        }
    }

    fn lend<'l>(
        piece: pipe::piece::Piece,
        turn: &mut crate::Turn<'_>,
        loan: crate::Loan<'l>,
    ) -> Result<Option<borrow::Cow<'l, [u8]>>, pipe::Cut> {
        Ok(match piece {
            pipe::piece::Piece::Own(bytes) => bytes.map(borrow::Cow::Owned),
            pipe::piece::Piece::Page(page) => {
                use crate::file::Page;
                Some(borrow::Cow::Borrowed(page.lend::<Page>(turn, loan)?))
            }
        })
    }

    fn to_owned(good: Option<borrow::Cow<'_, [u8]>>) -> Result<Option<Vec<u8>>, pipe::Cut> {
        Ok(good.map(borrow::Cow::into_owned))
    }
}
