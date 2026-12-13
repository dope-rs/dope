use crate::{Backend, bpf::sealed};
use dope_sys::{Errno, kernel};
use linux_raw_sys::general;
use o3::base::marker::ThreadBound;
use std::{
    mem::size_of_val,
    os::fd::{AsRawFd as _, BorrowedFd, OwnedFd},
    ptr,
};
impl Link {
    pub fn try_ingress(iface: &std::ffi::CStr, text: &[u8]) -> Result<Link, Errno> {
        // SAFETY: The iface is NUL-terminated and borrowed throughout the call.
        let index = unsafe { libc::if_nametoindex(iface.as_ptr()) };
        if index == 0 {
            // SAFETY: if_nametoindex failed and set the current errno.
            return Err(unsafe { kernel::raw::Code::last::<Backend>() }.into());
        }
        let program = sealed::load(text, 3, TCX_INGRESS, 0)?;
        let attr = [program.as_raw_fd() as u32, index, TCX_INGRESS, 0];
        // SAFETY: TCX link creation consumes this fixed four-word input prefix.
        let fd = unsafe { sealed::create(LINK_CREATE, &attr) }?;
        Ok(Link {
            _fd: fd,
            _bound: ThreadBound::NEW,
        })
    }

    pub fn try_select(socket: BorrowedFd<'_>, text: &[u8]) -> Result<(), Errno> {
        let program = sealed::load(text, 21, 39, 0)?;
        let fd = program.as_raw_fd();
        // SAFETY: A live socket and program stay borrowed until setsockopt returns.
        unsafe {
            kernel::raw::Status::new(libc::setsockopt(
                socket.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_ATTACH_REUSEPORT_EBPF,
                ptr::from_ref(&fd).cast(),
                size_of_val(&fd) as libc::socklen_t,
            ))
            .try_zero::<Backend, Errno>()
        }
    }

    pub fn try_release() -> Result<(), Errno> {
        let mut header = general::__user_cap_header_struct {
            version: general::_LINUX_CAPABILITY_VERSION_3,
            pid: 0,
        };
        let mut caps = [general::__user_cap_data_struct {
            effective: 0,
            permitted: 0,
            inheritable: 0,
        }; 2];
        // SAFETY: Version 3 writes two capability records for the calling thread.
        unsafe {
            sealed::status(libc::syscall(
                libc::SYS_capget,
                &mut header,
                caps.as_mut_ptr(),
            ))
        }?;
        for role in [general::CAP_BPF, general::CAP_NET_ADMIN] {
            let mask = !(1_u32 << (role % 32));
            let set = &mut caps[(role / 32) as usize];
            set.effective &= mask;
            set.permitted &= mask;
            set.inheritable &= mask;
        }
        // SAFETY: Both records remain initialized, only the two roles are cleared.
        unsafe { sealed::status(libc::syscall(libc::SYS_capset, &header, caps.as_ptr())) }
    }
}
const LINK_CREATE: u32 = 28;
const TCX_INGRESS: u32 = 46;
pub struct Link {
    _fd: OwnedFd,
    _bound: ThreadBound,
}
