use dope_sys::{io::Close as _, kernel};

use crate::{Ring, error, reactor::register::Cleanup};

#[derive(Debug)]
pub struct Attempt<T> {
    ring: Ring<T>,
    error: kernel::Errno<error::Register<20>>,
}
impl<T> Attempt<T> {
    pub(crate) const fn new(ring: Ring<T>, error: kernel::Errno<error::Register<20>>) -> Self {
        Self { ring, error }
    }

    pub fn try_close(self) -> Result<kernel::Errno<error::Register<20>>, Cleanup<T>> {
        let Self { ring, error } = self;
        match ring.try_close() {
            Ok(()) => Ok(error),
            Err(ring) => Err(Cleanup::new(ring, error)),
        }
    }
}
