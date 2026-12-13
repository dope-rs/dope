use std::{io, num};

use crate::{Errno, kernel};

/// Access to the calling thread's native error slot.
pub trait Source {
    fn try_get() -> Result<Option<Errno>, kernel::Invalid> {
        num::NonZero::new(read()).map(Errno::try_from).transpose()
    }

    fn clear();
}

pub(super) fn read() -> i32 {
    match io::Error::last_os_error().raw_os_error() {
        Some(code) => code,
        None => unreachable!("errno"),
    }
}
