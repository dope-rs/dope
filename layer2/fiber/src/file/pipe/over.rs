use crate::file::pipe::{self, line};
use std::{pin, rc, task};

/// until a stream is whole on both sides; it ends without being awaited too
pub struct Over(pub(super) Option<rc::Rc<line::Line>>);

impl crate::Op for Over {
    type Output = Result<(), pipe::Cut>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use crate::file::pipe::line::Stage;
        let Some(line) = &self.0 else {
            return task::Poll::Ready(Ok(()));
        };
        match line.stage.get() {
            Stage::On => {
                line.last.register(turn.wake());
                task::Poll::Pending
            }
            Stage::Over => task::Poll::Ready(Ok(())),
            Stage::Cut(cut) => task::Poll::Ready(Err(cut)),
        }
    }
}
