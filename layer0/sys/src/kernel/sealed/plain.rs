use crate::{kernel::sealed::name, socket::msg};
use std::os::fd;

// SAFETY: C's own signatures; each call is sound for any arguments of these types
unsafe extern "C" {
    pub(crate) safe fn _exit(code: libc::c_int) -> !;
    pub(crate) safe fn getegid() -> libc::gid_t;
    pub(crate) safe fn getrlimit(what: libc::c_int, limit: &mut libc::rlimit) -> libc::c_int;
    pub(crate) safe fn linkat(
        from: fd::BorrowedFd<'_>,
        old: name::Name<'_>,
        to: fd::BorrowedFd<'_>,
        new: name::Name<'_>,
        flags: libc::c_int,
    ) -> libc::c_int;
    pub(crate) safe fn listen(file: fd::BorrowedFd<'_>, depth: libc::c_int) -> libc::c_int;
    pub(crate) safe fn mkdirat(
        dir: fd::BorrowedFd<'_>,
        path: name::Name<'_>,
        mode: libc::mode_t,
    ) -> libc::c_int;
    pub(crate) safe fn renameat(
        from: fd::BorrowedFd<'_>,
        old: name::Name<'_>,
        to: fd::BorrowedFd<'_>,
        new: name::Name<'_>,
    ) -> libc::c_int;
    pub(crate) safe fn sendmsg(
        file: fd::BorrowedFd<'_>,
        message: &msg::Message,
        flags: libc::c_int,
    ) -> libc::ssize_t;
    pub(crate) safe fn setrlimit(what: libc::c_int, limit: &libc::rlimit) -> libc::c_int;
    pub(crate) safe fn shutdown(file: fd::BorrowedFd<'_>, how: libc::c_int) -> libc::c_int;
    pub(crate) safe fn socket(
        domain: libc::c_int,
        kind: libc::c_int,
        protocol: libc::c_int,
    ) -> libc::c_int;
    pub(crate) safe fn unlinkat(
        dir: fd::BorrowedFd<'_>,
        path: name::Name<'_>,
        flags: libc::c_int,
    ) -> libc::c_int;
}
