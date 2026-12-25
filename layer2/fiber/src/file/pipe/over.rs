use crate::file::pipe::{self, line};
use std::{pin, rc, task};

/// until a stream is whole on both sides
pub(super) struct Over(pub(super) rc::Rc<line::Line>);

impl crate::Op for Over {
    type Output = Result<(), pipe::Cut>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use crate::file::pipe::line::Stage;
        match self.0.stage.get() {
            Stage::On => {
                self.0.last.register(turn.wake());
                task::Poll::Pending
            }
            Stage::Over => task::Poll::Ready(Ok(())),
            Stage::Cut(cut) => task::Poll::Ready(Err(cut)),
        }
    }
}
