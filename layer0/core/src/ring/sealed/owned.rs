use std::os::fd::{FromRawFd, OwnedFd};

use dope_sys::io::reactor::event::fault;

use crate::ring::{Decoded, sealed::packet::Opened};

pub(super) fn decode(origin: Opened) -> Decoded<OwnedFd> {
    let result = origin
        .outcome()
        .bytes()
        .map_err(fault::Violation::Outcome)?;
    // SAFETY: this is the original unconsumed native result.
    Ok(match result {
        Ok(value) => Ok(unsafe { OwnedFd::from_raw_fd(value.get() as i32) }),
        Err(errno) => Err(errno),
    })
}
