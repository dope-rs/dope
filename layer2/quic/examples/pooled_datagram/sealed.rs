use std::os::fd::BorrowedFd;

// SAFETY: the process owns stdin for its lifetime. This example only borrows it.
pub(super) const STDIN: BorrowedFd<'static> = unsafe { BorrowedFd::borrow_raw(0) };
// SAFETY: the process owns stdout for its lifetime. Only a duplicate is closed.
pub(super) const STDOUT: BorrowedFd<'static> = unsafe { BorrowedFd::borrow_raw(1) };
// SAFETY: the process owns stderr for its lifetime. Only a duplicate is closed.
pub(super) const STDERR: BorrowedFd<'static> = unsafe { BorrowedFd::borrow_raw(2) };
