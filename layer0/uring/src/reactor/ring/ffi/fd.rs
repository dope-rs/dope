use std::{
    marker, mem, num,
    os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd},
    ptr,
};

use dope_sys::{kernel, ring::register::Unregister};
use libc::c_int;
use o3::base::num::bounded;

use crate::{
    Backend, error,
    reactor::{register, ring, ring::enter::Timeout, sq},
};

const _: () = assert!(mem::size_of::<libc::c_long>() == mem::size_of::<libc::ssize_t>());

#[derive(Debug)]
pub(crate) struct Fd(OwnedFd);

/// One live io_uring enter authority with its required ABI flag coupled.
#[derive(Clone, Copy)]
pub(crate) struct Binding<'a> {
    raw: u32,
    base: u8,
    owner: marker::PhantomData<&'a ()>,
}

#[repr(C)]
struct Arguments {
    signal_mask: u64,
    signal_mask_size: u32,
    minimum_wait_microseconds: u32,
    timespec: u64,
}

impl Fd {
    pub(crate) fn target(&self) -> Binding<'_> {
        Binding {
            raw: self.0.as_raw_fd() as u32,
            base: 0,
            owner: marker::PhantomData,
        }
    }

    pub(crate) fn raw(&self) -> u32 {
        self.0.as_raw_fd() as u32
    }

    pub(crate) fn setup(
        entries: num::NonZero<u32>,
        params: &mut ring::ffi::Parameters,
    ) -> Result<Self, kernel::Errno<error::Setup>> {
        // SAFETY: params names initialized writable storage of the exact
        // io_uring_params ABI type for the complete syscall.
        unsafe {
            let raw = libc::syscall(
                libc::SYS_io_uring_setup,
                entries.get() as libc::c_long,
                params as *mut _ as usize as libc::c_long,
            );
            let value = kernel::raw::Status::new(raw as RawFd)
                .try_value::<Backend, kernel::Errno<error::Setup>>()?;
            Ok(Self(OwnedFd::from_raw_fd(value.get())))
        }
    }

    pub(crate) fn register<P, const VALUE: c_int, const COUNT: u32, const OPCODE: u32>(
        &self,
        op: ring::ffi::Register<P, ring::ffi::Exact<VALUE>, COUNT, OPCODE>,
        payload: &mut P,
    ) -> Result<(), kernel::Errno<error::Register<OPCODE>>> {
        self.try_register(op, payload)?;
        Ok(())
    }

    fn try_register<P, O, const COUNT: u32, const OPCODE: u32>(
        &self,
        op: ring::ffi::Register<P, O, COUNT, OPCODE>,
        payload: &mut P,
    ) -> Result<kernel::raw::Count, kernel::Errno<error::Register<OPCODE>>> {
        let opcode = op.opcode();
        loop {
            // SAFETY: op owns P's exact ABI and the exclusive borrow keeps
            // its storage live for the complete syscall.
            let result = unsafe {
                let raw = libc::syscall(
                    libc::SYS_io_uring_register,
                    self.0.as_raw_fd() as libc::c_long,
                    opcode as libc::c_long,
                    payload as *mut P as usize as libc::c_long,
                    COUNT as libc::c_long,
                );
                kernel::raw::Status::from_count(raw as libc::ssize_t)
                    .try_count::<Backend, kernel::Errno<error::Register<OPCODE>>>()
            };
            match result {
                Err(errno) if errno.is_code(dope_sys::Errno::INTERRUPTED) => continue,
                outcome => return outcome,
            }
        }
    }

    pub(crate) fn try_release(
        &self,
        auth: &register::Authority,
    ) -> Result<(), kernel::Errno<Unregister>> {
        let mut payload = ring::ffi::Resource {
            offset: auth.index(),
            reserved: 0,
            data: 0,
        };
        self.register(ring::ffi::UNREGISTER, &mut payload)
            .map_err(|error| kernel::Errno::from(dope_sys::Errno::from(error)))
    }

    pub(crate) fn cancel_all(
        &self,
        payload: &mut ring::ffi::SyncCancel,
    ) -> Result<(), kernel::Errno<error::Register<24>>> {
        match self.cancel(payload) {
            Ok(_) => Ok(()),
            Err(error) if error.is_code(dope_sys::Errno::NOT_FOUND) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// The single synchronous-cancel boundary; an absent target is a result the
    /// callers interpret, not an error this boundary reports.
    pub(crate) fn cancel(
        &self,
        payload: &mut ring::ffi::SyncCancel,
    ) -> Result<bounded::raw::U32<0, { i32::MAX as u32 }>, kernel::Errno<error::Register<24>>> {
        Ok(self
            .try_register(ring::ffi::REGISTER_SYNC_CANCEL, payload)?
            .bounded())
    }
}

impl<'a> Binding<'a> {
    pub(crate) fn try_enter<const WAIT: bool>(
        self,
        submit: sq::Pending,
        progress: bool,
        timeout: Option<&Timeout>,
    ) -> Result<(), kernel::Errno<error::Enter>> {
        use crate::reactor::ring::ffi;

        let submit: bounded::raw::U32<0, { u32::MAX }> = submit.into();
        let submit = submit.get();
        let target = self.raw;
        let mut flags = u32::from(self.base);
        if WAIT || progress {
            flags |= ffi::ENTER_GETEVENTS;
        }
        let ext;
        let (args, size) = if WAIT && let Some(timeout) = timeout {
            flags |= ffi::ENTER_EXT_ARG;
            ext = Arguments {
                signal_mask: 0,
                signal_mask_size: 0,
                minimum_wait_microseconds: 0,
                timespec: ptr::from_ref(&timeout.0) as u64,
            };
            (ptr::from_ref(&ext), mem::size_of::<Arguments>())
        } else {
            (ptr::null(), mem::size_of::<libc::sigset_t>())
        };
        // SAFETY: target identifies this ring or its registered index and args
        // names size readable bytes for io_uring_enter.
        unsafe {
            let result = libc::syscall(
                libc::SYS_io_uring_enter,
                target as libc::c_long,
                submit as libc::c_long,
                WAIT as libc::c_long,
                flags as libc::c_long,
                args as usize as libc::c_long,
                size as libc::c_long,
            );
            kernel::raw::Status::from_count(result as libc::ssize_t)
                .try_count::<Backend, kernel::Errno<error::Enter>>()
        }?;
        Ok(())
    }

    pub(crate) const fn registered(auth: &'a register::Authority) -> Self {
        Self {
            raw: auth.index(),
            base: ring::ffi::ENTER_REGISTERED as u8,
            owner: marker::PhantomData,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<Arguments>() == 24);
    assert!(mem::size_of::<Fd>() == mem::size_of::<RawFd>());
    assert!(mem::size_of::<Binding<'static>>() == 2 * mem::size_of::<u32>());
};
