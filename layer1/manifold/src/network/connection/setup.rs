use std::mem;

use dope_core::io::{fd::handles, socket::pending};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Phase {
    Creating,
    Idle,
    Tuning,
    Connecting,
    Connected,
}

#[repr(C)]
pub(super) union Payload<'d> {
    pub(super) creating: mem::ManuallyDrop<handles::Creation<'d>>,
    pub(super) descriptor: mem::ManuallyDrop<handles::Descriptor<'d>>,
    pub(super) tuning: mem::ManuallyDrop<pending::Tuning<'d>>,
    pub(super) connecting: mem::ManuallyDrop<pending::Connection<'d>>,
}

#[repr(C)]
pub(crate) struct Setup<'d> {
    pub(super) phase: Phase,
    pub(super) payload: Payload<'d>,
}

pub(crate) enum Completion<E = dope_core::Errno> {
    Ready,
    Failed(E),
    Cancelled,
    Stale,
}

pub(crate) enum Submission {
    Pending,
    Failed(pending::Cause),
}

pub(crate) enum Cancellation {
    Ready,
    Pending,
    Retry,
    #[cfg(target_os = "macos")]
    Rejected(dope_core::driver::retained::flight::cancel::Failure),
}

const _: () = {
    assert!(mem::size_of::<Setup<'_>>() == 4 * mem::size_of::<usize>());
    assert!(mem::size_of::<handles::Creation<'_>>() >= mem::size_of::<pending::Connection<'_>>());
    assert!(mem::align_of::<handles::Creation<'_>>() == mem::align_of::<pending::Connection<'_>>());
    assert!(mem::align_of::<Setup<'_>>() == mem::align_of::<pending::Connection<'_>>());
    assert!(mem::align_of::<pending::Tuning<'_>>() == mem::align_of::<handles::Descriptor<'_>>());
    assert!(
        mem::align_of::<pending::Connection<'_>>() == mem::align_of::<handles::Descriptor<'_>>()
    );
};
