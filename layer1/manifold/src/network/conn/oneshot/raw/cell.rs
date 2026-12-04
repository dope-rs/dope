use dope_core::dope_sys::io::reactor::event::{Report, kind};
use std::{
    mem::{self, ManuallyDrop, MaybeUninit},
    ptr,
};

use dope_core::{
    driver::{life, retained::flight},
    io::{
        fd::handles,
        socket::{Prepared, option, pending},
        transfer,
    },
};
use o3::{base::time::Positive, mem::slot};

#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum Phase {
    Creating,
    ConnectRetry,
    Connecting,
    SendRetry,
    Sending,
}

#[repr(C)]
pub(super) union Native<'d> {
    pub(super) creating: ManuallyDrop<handles::Creation<'d>>,
    pub(super) connecting: ManuallyDrop<pending::raw::Owner<'d, kind::Connect, ()>>,
    pub(super) descriptor: ManuallyDrop<handles::Descriptor<'d>>,
    pub(super) sending: ManuallyDrop<Sending<'d>>,
}

#[repr(C)]
pub(super) struct Sending<'d> {
    pub(super) fd: handles::Descriptor<'d>,
    pub(super) flight: flight::Flight<'d, kind::Send>,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(super) struct Config {
    pub(super) send_window: Positive,
    pub(super) options: option::Set,
}

#[repr(C)]
pub(super) union Detail {
    pub(super) connect: Config,
    pub(super) bytes: transfer::NonZero,
}

#[repr(C)]
pub(super) struct State<'d> {
    pub(super) kind: Phase,
    pub(super) native: Native<'d>,
    pub(super) detail: Detail,
}

impl<'d> State<'d> {
    pub(super) fn new(
        socket: handles::Creation<'d>,
        window: Positive,
        options: option::Set,
    ) -> Self {
        Self {
            kind: Phase::Creating,
            native: Native {
                creating: ManuallyDrop::new(socket),
            },
            detail: Detail {
                connect: Config {
                    send_window: window,
                    options,
                },
            },
        }
    }
}

impl Drop for State<'_> {
    fn drop(&mut self) {
        // SAFETY: the actual typed phase names the one initialized native field.
        // Config and completed-byte metadata are Copy and have no destructor.
        unsafe {
            match self.kind {
                Phase::Creating => ManuallyDrop::drop(&mut self.native.creating),
                Phase::Connecting => ManuallyDrop::drop(&mut self.native.connecting),
                Phase::ConnectRetry | Phase::SendRetry => {
                    ManuallyDrop::drop(&mut self.native.descriptor)
                }
                Phase::Sending => ManuallyDrop::drop(&mut self.native.sending),
            }
        }
    }
}

pub(in crate::network::conn::oneshot) struct Cell<'d, A: 'd, P: Prepared, B: 'd> {
    pub(super) authority: Option<A>,
    pub(super) address: P,
    pub(super) phase: State<'d>,
    pub(super) payload: B,
    pub(super) offset: usize,
}

impl<'d, A, P: Prepared, B> Cell<'d, A, P, B> {
    /// # Safety
    /// The current row exclusively owns its descriptor prefix and must be forgotten after release.
    pub(super) unsafe fn close(
        cell: *mut Self,
        driver: &mut life::Lifecycle<'d, impl Report<Event = crate::Reported>>,
    ) -> Option<A> {
        // SAFETY: the terminal phase left exactly its descriptor prefix initialized.
        // This final owner consumes payload fields before the retained descriptor.
        unsafe {
            let fd = (&raw mut (*cell).phase.native.descriptor)
                .cast::<MaybeUninit<handles::Descriptor<'d>>>();
            let value = Self::consume::<false>(cell);
            driver.release(slot::raw::Vacant::new(&mut *fd).assume_init());
            value
        }
    }

    /// # Safety
    /// The current row retains its payload and authority. NATIVE must equal native ownership.
    /// Forget the row after consuming its fields.
    pub(super) unsafe fn consume<const NATIVE: bool>(cell: *mut Self) -> Option<A> {
        // SAFETY: the consumed owner transfers each initialized field once.
        unsafe {
            let value = (&raw const (*cell).authority).read();
            if NATIVE {
                ptr::drop_in_place(&raw mut (*cell).phase);
            }
            ptr::drop_in_place(&raw mut (*cell).payload);
            value
        }
    }
}

const _: () = {
    assert!(
        mem::size_of::<handles::Creation<'_>>()
            == mem::size_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(mem::size_of::<handles::Creation<'_>>() == mem::size_of::<Sending<'_>>());
    assert!(
        mem::align_of::<handles::Creation<'_>>()
            == mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(
        mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
            == mem::align_of::<handles::Descriptor<'_>>()
    );
    assert!(mem::align_of::<Sending<'_>>() == mem::align_of::<handles::Descriptor<'_>>());
    assert!(mem::offset_of!(Sending<'_>, fd) == 0);
    assert!(
        mem::offset_of!(State<'_>, detail)
            == mem::offset_of!(State<'_>, native) + mem::size_of::<Native<'_>>()
    );
    assert!(mem::align_of::<Config>() <= mem::align_of::<Native<'_>>());
    assert!(mem::size_of::<Detail>() == mem::size_of::<Config>());
    assert!(mem::size_of::<State<'_>>() <= 88);
};
