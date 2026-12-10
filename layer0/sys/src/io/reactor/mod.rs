pub mod complete;
pub mod event;
pub mod read;
pub mod ready;
pub mod retry;
pub mod submit;
use crate::Errno;

/// No queue admission is available for this submission.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Full;

impl Full {
    pub fn retry(self, retry: &mut bool) -> Self {
        *retry = true;
        self
    }
}

/// Failure while creating a kernel event queue.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Create {
    Open(Errno),
    Cloexec(Errno),
}
