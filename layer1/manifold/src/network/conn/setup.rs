use dope_core::dope_sys::engine::admit;
use dope_core::dope_sys::io::reactor::event::kind;
use dope_core::{Backend, driver::result::poll};
use std::{
    mem::{self, ManuallyDrop},
    ptr,
    task::Poll,
};

use crate::network::conn::{
    pool::change::{self, close},
    state,
};
use dope_core::{
    driver::{self, retained::flight, schedule::ready},
    io::{fd::handles, socket::pending},
};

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
    pub(super) tuning: mem::ManuallyDrop<pending::raw::Owner<'d, kind::Tuning>>,
    pub(super) connecting: mem::ManuallyDrop<pending::raw::Owner<'d, kind::Connect, ()>>,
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

impl<'d> Setup<'d> {
    pub(crate) fn creating(value: handles::Creation<'d>) -> Self {
        Self {
            phase: Phase::Creating,
            payload: Payload {
                creating: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn idle(value: handles::Descriptor<'d>) -> Self {
        Self {
            phase: Phase::Idle,
            payload: Payload {
                descriptor: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn tuning(value: pending::raw::Owner<'d, kind::Tuning>) -> Self {
        Self {
            phase: Phase::Tuning,
            payload: Payload {
                tuning: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn connected(value: handles::Descriptor<'d>) -> Self {
        Self {
            phase: Phase::Connected,
            payload: Payload {
                descriptor: ManuallyDrop::new(value),
            },
        }
    }

    pub(crate) fn fd(&self) -> Option<&handles::Descriptor<'d>> {
        // SAFETY: the owning phase names exactly one initialized native field.
        unsafe {
            match self.phase {
                Phase::Creating => None,
                Phase::Idle | Phase::Connected => Some(&self.payload.descriptor),
                Phase::Tuning => Some(self.payload.tuning.fd()),
                Phase::Connecting => Some(self.payload.connecting.fd()),
            }
        }
    }

    pub(crate) fn ready_handle(&self) -> ready::Handle<'d> {
        // SAFETY: every phase retains its native lease until its consuming transition.
        unsafe {
            match self.phase {
                Phase::Creating => self.payload.creating.ready_handle(),
                Phase::Idle | Phase::Connected => self.payload.descriptor.ready_handle(),
                Phase::Tuning => self.payload.tuning.fd().ready_handle(),
                Phase::Connecting => self.payload.connecting.fd().ready_handle(),
            }
        }
    }

    pub(crate) fn terminal(
        &mut self,
    ) -> Option<(change::raw::Native<'d>, ready::Handle<'d>, close::Kind)> {
        // SAFETY: actual phase selection lends the original initialized field.
        // The native witness transfers no destruction until resident retirement.
        unsafe {
            Some(match self.phase {
                Phase::Creating => {
                    let value = &mut *self.payload.creating;
                    (
                        change::raw::Native::Creating(ptr::NonNull::from(&mut *value)),
                        value.ready_handle(),
                        close::Kind::Opening,
                    )
                }
                Phase::Idle => {
                    let value = &mut *self.payload.descriptor;
                    (
                        change::raw::Native::Descriptor(ptr::NonNull::from(&mut *value)),
                        value.ready_handle(),
                        close::Kind::Opening,
                    )
                }
                Phase::Connected => {
                    let value = &mut *self.payload.descriptor;
                    (
                        change::raw::Native::Descriptor(ptr::NonNull::from(&mut *value)),
                        value.ready_handle(),
                        close::Kind::Connected,
                    )
                }
                Phase::Tuning | Phase::Connecting => return None,
            })
        }
    }

    pub(crate) fn cancel(
        &mut self,
        close: &mut state::Close,
        driver: &mut driver::Local<'d>,
    ) -> Result<
        Poll<()>,
        admit::Error<<Backend as admit::Native>::Error<(flight::Echo, admit::Cause<poll::Cause>)>>,
    > {
        // SAFETY: pending phases retain the exact native cancellation owner.
        let result = unsafe {
            match self.phase {
                Phase::Tuning if close.can_cancel() => (&mut *self.payload.tuning)
                    .try_cancel(driver)
                    .map_err(admit::Error::Full),
                Phase::Connecting if close.can_cancel() => {
                    (&mut *self.payload.connecting).try_cancel(driver)
                }
                Phase::Tuning | Phase::Connecting => return Ok(Poll::Pending),
                Phase::Creating | Phase::Idle | Phase::Connected => {
                    return Ok(Poll::Ready(()));
                }
            }
        };
        match result {
            Ok(()) => {
                close.mark_cancel();
                Ok(Poll::Pending)
            }
            Err(error @ admit::Error::Full(_)) => Err(error),
            Err(error @ admit::Error::Rejected(_)) => {
                close.deny_cancel();
                Err(error)
            }
        }
    }

    pub(in crate::network::conn) fn established(&self) -> Option<&handles::Descriptor<'d>> {
        match self.phase {
            // SAFETY: Connected retains this initialized descriptor prefix.
            Phase::Connected => Some(unsafe { &self.payload.descriptor }),
            Phase::Creating | Phase::Idle | Phase::Tuning | Phase::Connecting => None,
        }
    }
}

impl Drop for Setup<'_> {
    fn drop(&mut self) {
        // SAFETY: normal destruction consumes exactly the phase's initialized field.
        // Field-wise terminal retirement consumes Setup itself without this Drop.
        unsafe {
            match self.phase {
                Phase::Creating => ManuallyDrop::drop(&mut self.payload.creating),
                Phase::Idle | Phase::Connected => ManuallyDrop::drop(&mut self.payload.descriptor),
                Phase::Tuning => ManuallyDrop::drop(&mut self.payload.tuning),
                Phase::Connecting => ManuallyDrop::drop(&mut self.payload.connecting),
            }
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Setup<'_>>() == 4 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<handles::Creation<'_>>()
            >= mem::size_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(
        mem::align_of::<handles::Creation<'_>>()
            == mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(
        mem::align_of::<Setup<'_>>()
            == mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
    );
    assert!(
        mem::align_of::<pending::raw::Owner<'_, kind::Tuning>>()
            == mem::align_of::<handles::Descriptor<'_>>()
    );
    assert!(
        mem::align_of::<pending::raw::Owner<'_, kind::Connect, ()>>()
            == mem::align_of::<handles::Descriptor<'_>>()
    );
};
