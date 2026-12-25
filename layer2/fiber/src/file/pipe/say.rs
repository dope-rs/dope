use crate::file::pipe;
use std::{pin, task};

/// a message that waits for the one before it
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Say<'a> {
    pub(super) out: &'a mut pipe::Out,
    pub(super) bytes: Option<Vec<u8>>,
}

impl crate::Op for Say<'_> {
    type Output = Result<(), pipe::Cut>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use std::task::ready;
        let Self { out, bytes } = self.get_mut();
        ready!(out.ready(turn))?;
        if let Some(bytes) = bytes.take() {
            out.start(bytes, turn.seen);
            if out.is_far() {
                return task::Poll::Ready(Ok(()));
            }
            ready!(out.ready(turn))?;
        }
        task::Poll::Ready(Ok(()))
    }
}
