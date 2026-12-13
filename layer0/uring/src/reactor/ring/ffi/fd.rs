use std::{
    mem, num,
    os::fd::{AsFd as _, AsRawFd as _, BorrowedFd, OwnedFd, RawFd},
    ptr,
};

use dope_sys::{kernel, ring::register::Unregister};
use o3::base::num::bounded;

use crate::{
    Backend, error,
    reactor::{register, ring, ring::enter::Timeout, sq},
};

const _: () = assert!(mem::size_of::<libc::c_long>() == mem::size_of::<libc::ssize_t>());

#[derive(Debug)]
pub(crate) struct Fd(OwnedFd);

#[derive(Clone, Copy)]
pub(crate) struct Binding<'a>(BorrowedFd<'a>);

#[repr(C)]
struct Arguments {
    signal_mask: u64,
    signal_mask_size: u32,
    minimum_wait_microseconds: u32,
    timespec: u64,
}

impl Fd {
    pub(crate) fn target(&self) -> Binding<'_> {
        Binding(self.0.as_fd())
    }

    #[cold]
    pub(crate) fn retire(&mut self, reader: OwnedFd) -> Option<dope_sys::Errno> {
        use dope_sys::{
            Errno,
            io::{
                fd::Fd as _,
                poll::{Entry, Poll as _},
            },
        };

        let mut failure = Backend::close(mem::replace(&mut self.0, reader)).err();
        let fd = self.0.as_fd();
        loop {
            match Backend::read_uninit(fd, &mut [mem::MaybeUninit::uninit()]) {
                Ok([]) => return failure,
                Err(error) if error.is_intr() => continue,
                Err(error) => failure.get_or_insert(error),
                Ok(_) => failure.get_or_insert(Errno::PROTOCOL),
            };
            let mut pipe = [Entry::readable(fd)];
            match Backend::wait::<_, Errno>(&mut pipe, -1) {
                Ok(events) if matches!(events.entries(), [event] if event.revents() & libc::POLLHUP != 0) =>
                {
                    return failure;
                }
                Err(error) if error.is_intr() => continue,
                Err(error) => failure.get_or_insert(error),
                Ok(_) => failure.get_or_insert(Errno::PROTOCOL),
            };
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
            kernel::raw::Status::try_owned::<Backend, kernel::Errno<error::Setup>>(raw as RawFd)
                .map(Self)
        }
    }

    pub(crate) fn register<P, const COUNT: u32, const OPCODE: u32>(
        &self,
        _op: ring::ffi::Register<P, COUNT, OPCODE>,
        payload: &mut P,
    ) -> Result<(), kernel::Errno<error::Register<OPCODE>>> {
        loop {
            // SAFETY: _op owns P's exact ABI and the exclusive borrow keeps
            // its storage live for the complete syscall.
            let result = unsafe {
                let raw = libc::syscall(
                    libc::SYS_io_uring_register,
                    self.0.as_raw_fd() as libc::c_long,
                    OPCODE as libc::c_long,
                    payload as *mut P as usize as libc::c_long,
                    COUNT as libc::c_long,
                );
                kernel::raw::Status::from_count(raw as libc::ssize_t)
                    .try_count::<Backend, kernel::Errno<error::Register<OPCODE>>>()
            };
            match result {
                Err(errno) if errno.is_code(dope_sys::Errno::INTERRUPTED) => continue,
                Ok(_) => return Ok(()),
                Err(error) => return Err(error),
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
}

impl Binding<'_> {
    pub(crate) fn try_enter<const WAIT: bool>(
        self,
        submit: sq::Pending,
        progress: bool,
        timeout: Option<&Timeout>,
    ) -> Result<(), kernel::Errno<error::Enter>> {
        use crate::reactor::ring::ffi;

        let submit: bounded::raw::U32<0, { u32::MAX }> = submit.into();
        let submit = submit.get();
        let target = self.0.as_raw_fd();
        let mut flags = if WAIT || progress {
            ffi::ENTER_GETEVENTS
        } else {
            0
        };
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
}

const _: () = {
    assert!(mem::size_of::<Arguments>() == 24);
    assert!(mem::size_of::<Fd>() == mem::size_of::<RawFd>());
    assert!(mem::size_of::<Binding<'static>>() == mem::size_of::<RawFd>());
};
