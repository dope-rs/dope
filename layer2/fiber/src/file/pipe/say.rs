use crate::file::pipe;
use std::{pin, task};

/// a message that waits for the one before it; given up, what a socket has begun goes with the next one
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Say<'a> {
    pub(super) out: &'a mut pipe::Out,
    pub(super) bytes: Option<&'a [u8]>,
}

impl crate::Op for Say<'_> {
    type Output = Result<(), pipe::Cut>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        use std::task::ready;
        let Self { out, bytes } = self.get_mut();
        ready!(out.poll_ready(turn))?;
        if let Some(bytes) = bytes.take() {
            out.start(bytes.to_vec());
            if out.is_far() {
                return task::Poll::Ready(Ok(()));
            }
            ready!(out.poll_ready(turn))?;
        }
        task::Poll::Ready(Ok(()))
    }
}
