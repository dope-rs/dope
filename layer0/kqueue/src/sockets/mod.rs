pub(crate) use handle::Handle;

mod handle;

pub fn peer_uid(fd: std::os::fd::BorrowedFd<'_>) -> Result<u32, dope_sys::Errno> {
    use dope_sys::{Errno, kernel};
    use std::os::fd::AsRawFd as _;

    let mut uid = 0;
    let mut gid = 0;
    // SAFETY: the admitted slot owns this fd; both outputs remain live for the call.
    let status = unsafe { libc::getpeereid(fd.as_raw_fd(), &mut uid, &mut gid) };
    // SAFETY: getpeereid returns zero or -1 and preserves the failing errno.
    unsafe { kernel::raw::Status::new(status).try_zero::<crate::Kqueue, Errno>() }?;
    Ok(uid)
}
