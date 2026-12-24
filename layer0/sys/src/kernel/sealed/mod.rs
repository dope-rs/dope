use crate::kernel;
use std::os::fd;

pub(crate) mod code;
pub(super) mod errno;
pub(crate) mod name;
pub(crate) mod plain;

const _: () = {
    use libc::{EAGAIN, EWOULDBLOCK};
    assert!(EAGAIN == EWOULDBLOCK);
};

#[cold]
pub(crate) fn failure(raw: libc::ssize_t) -> kernel::Error {
    if raw != -1 {
        kernel::raw::Native::invalid(format_args!("result {raw}"));
    }
    use std::io::Error;
    Error::last_os_error().into()
}

pub(crate) fn transfer(raw: libc::ssize_t) -> Result<crate::Count, kernel::Error> {
    use crate::LIMIT;
    use o3::proof::outcome::Diverge;
    const MOST: crate::Count = crate::Count::fixed::<{ LIMIT as u64 }>();
    match MOST.amount(raw) {
        Ok(count) => Ok(count),
        Err(Diverge::Lesser(value)) => Err(failure(value)),
        Err(Diverge::Above(excess)) => {
            kernel::raw::Native::invalid(format_args!("transfer {excess:?}"))
        }
    }
}

pub(crate) fn extent<'a>(
    raw: libc::ssize_t,
    output: &mut &'a mut [u8],
) -> Result<&'a mut [u8], kernel::Error> {
    match output.split_off_mut(..raw as usize) {
        Some(bytes) => Ok(bytes),
        None => Err(failure(raw)),
    }
}

pub(crate) fn written<'a>(
    raw: libc::ssize_t,
    input: &mut &'a [u8],
) -> Result<&'a [u8], kernel::Error> {
    match input.split_off(..raw as usize) {
        Some(bytes) => Ok(bytes),
        None => Err(failure(raw)),
    }
}

/// a second descriptor of the file, the first free one from `min` on
pub(crate) fn dup(
    file: fd::BorrowedFd<'_>,
    min: libc::c_int,
) -> Result<fd::OwnedFd, kernel::Error> {
    use crate::kernel::sealed::code::Code;
    let raw = Code::Dup.run(file, min);
    // SAFETY: a fresh descriptor, or -1 with errno set
    unsafe { kernel::raw::Native::owned(raw) }
}
