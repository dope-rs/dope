use crate::file;
use std::{pin, task};

/// a message that waits for the one before it; given up, it goes on whole with the next one if it has begun
#[must_use = "an operation does nothing unless it is awaited"]
pub struct Sent<'a> {
    pub(super) goes: &'a mut file::Goes,
    pub(super) bytes: Option<Vec<u8>>,
}

impl crate::Op for Sent<'_> {
    type Output = Result<(), file::Fault>;

    fn poll(self: pin::Pin<&mut Self>, turn: &mut crate::Turn<'_>) -> task::Poll<Self::Output> {
        let Self { goes, bytes } = self.get_mut();
        loop {
            use std::task::ready;
            ready!(goes.poll(turn))?;
            let Some(bytes) = bytes.take() else {
                return task::Poll::Ready(Ok(()));
            };
            goes.start(bytes, None);
        }
    }
}
