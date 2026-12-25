use crate::{
    kernel, ring,
    socket::{self, option},
};
use std::{os::fd, ptr};

/// # Safety
///
/// entries, returns and lent memory are treated as io_uring does, and the queues live as long as the kernel
pub unsafe trait Kernel: Sized {
    const STAGE: i32;
    /// a kernel thread reads the entries at any time, not only within `enter`
    const AWAY: bool;

    /// once for a descriptor whose bytes have no place, before its first entry
    fn unblock(_: fd::BorrowedFd<'_>) {}
    fn open(plan: &ring::Plan) -> Result<(Self, ring::raw::Queues), ring::Refuse>;
    /// runs once on a fresh ring: refuses a kernel that would fail later
    fn check(_: &mut ring::raw::Port<Self>) -> Result<(), ring::Refuse> {
        Ok(())
    }
    /// nanoseconds on the clock by which `enter` waits
    fn mono(&self) -> u64 {
        use crate::System;
        System::mono()
    }
    fn enter(&mut self, count: u32, until: ring::raw::Until) -> Result<u32, kernel::Error>;
    fn is_whole(&self) -> bool;
    fn install(&mut self, slot: u32, file: fd::BorrowedFd<'_>) -> Result<(), kernel::Error>;
    fn socket(
        &mut self,
        slot: u32,
        domain: socket::Domain,
        options: &option::Values,
    ) -> Result<(), kernel::Error>;
    fn provide(
        &mut self,
        group: u16,
        count: ring::Depth,
    ) -> Result<ptr::NonNull<ring::raw::Buf>, kernel::Error>;
    fn recall(&mut self) -> ring::raw::Recall {
        ring::raw::Recall::Over
    }
}
