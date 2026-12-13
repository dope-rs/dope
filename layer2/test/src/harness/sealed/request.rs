use std::{
    mem::offset_of,
    os::fd::{AsRawFd as _, BorrowedFd},
    ptr,
};

use dope_core::Errno;

const REST: usize = size_of::<libc::ifreq>() - libc::IFNAMSIZ - 4;

#[repr(C)]
struct IfRequest {
    name: [u8; libc::IFNAMSIZ],
    mtu: [u8; 4],
    rest: [u8; REST],
    align: [libc::ifreq; 0],
}

const _: () = {
    assert!(libc::IFNAMSIZ >= 4);
    assert!(size_of::<libc::c_int>() == 4);
    assert!(size_of::<IfRequest>() == size_of::<libc::ifreq>());
    assert!(align_of::<IfRequest>() == align_of::<libc::ifreq>());
    assert!(offset_of!(IfRequest, name) == offset_of!(libc::ifreq, ifr_name));
    assert!(offset_of!(IfRequest, mtu) == offset_of!(libc::ifreq, ifr_ifru.ifru_mtu));
};

struct Completed<'a>(&'a mut IfRequest);

impl IfRequest {
    fn loopback() -> Self {
        let mut name = [0; libc::IFNAMSIZ];
        name[..3].copy_from_slice(b"lo0");
        Self {
            name,
            mtu: [0; 4],
            rest: [0; REST],
            align: [],
        }
    }

    fn try_query(&mut self, file: BorrowedFd<'_>) -> Result<Completed<'_>, Errno> {
        let request = ptr::from_mut(self).cast::<libc::ifreq>();
        super::try_zero(unsafe { libc::ioctl(file.as_raw_fd(), libc::SIOCGIFMTU, request) })?;
        Ok(Completed(self))
    }
}

impl Completed<'_> {
    fn mtu(self) -> i32 {
        i32::from_ne_bytes(self.0.mtu)
    }
}

pub(in crate::harness) fn loop_mtu(file: BorrowedFd<'_>) -> Result<i32, Errno> {
    Ok(IfRequest::loopback().try_query(file)?.mtu())
}
