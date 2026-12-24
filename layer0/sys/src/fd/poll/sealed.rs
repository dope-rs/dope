use crate::fd;

pub(super) fn probe<const N: usize>(entries: &mut [fd::poll::Entry<'_>; N], millis: i32) -> i32 {
    const { assert!(N <= i32::MAX as usize) };
    // SAFETY: exclusive native entries with their count
    unsafe { libc::poll(entries.as_mut_ptr().cast(), N as _, millis) }
}
