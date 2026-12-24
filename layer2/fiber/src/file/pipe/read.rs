use crate::file::pipe;
use std::{pin, task};

/// what comes next
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Read<'a>(pub(super) &'a mut pipe::Come);

impl crate::Op for Read<'_> {
    type Output = Result<Option<Vec<u8>>, pipe::Cut>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use crate::file::pipe::Side;
        let pipe::Come { side, read } = &mut *self.get_mut().0;
        match side {
            Side::Line(line) => line.read(turn),
            Side::Link(link) => {
                use crate::{Loan, ask::part::Try as _};
                use std::task::ready;
                let page = pin::Pin::new(read.get_or_insert_with(|| link.read()));
                let bytes = ready!(page.look(turn, Loan::HERE)).map(<[u8]>::to_vec);
                *read = None;
                let bytes = bytes.map_err(|_lost| pipe::Cut(None))?;
                task::Poll::Ready(Ok((!bytes.is_empty()).then_some(bytes)))
            }
        }
    }
}
