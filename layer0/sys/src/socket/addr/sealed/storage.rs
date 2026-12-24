use crate::socket::{self, addr};
use o3::proof::{self, outcome};

/// space for one socket address and its length
#[derive(Clone, Copy)]
#[repr(C)]
pub struct Storage {
    align: [libc::sockaddr_storage; 0],
    bytes: [u8; addr::CAPACITY],
    len: libc::socklen_t,
}

impl proof::Primal for Storage {
    const BLANK: Self = Self {
        align: [],
        bytes: [0; addr::CAPACITY],
        len: addr::CAPACITY as libc::socklen_t,
    };
}

impl Storage {
    /// give the kernel the full capacity so it can return the address length
    pub fn prepare(&mut self) -> (*mut libc::sockaddr, *mut libc::socklen_t) {
        use std::ptr::from_mut;
        self.len = addr::CAPACITY as libc::socklen_t;
        (self.bytes.as_mut_ptr().cast(), from_mut(&mut self.len))
    }

    pub(crate) fn observed(&self) -> Result<socket::Addr<'_>, outcome::Diverge<u32, u32>> {
        use o3::proof::range::Fitted;
        Ok(socket::Addr::new(&self.bytes, Fitted::try_new(self.len)?))
    }
}

const _: () = {
    use std::mem::offset_of;
    assert!(addr::CAPACITY <= libc::socklen_t::MAX as usize);
    assert!(align_of::<Storage>() == align_of::<libc::sockaddr_storage>());
    assert!(offset_of!(Storage, bytes) == 0);
    assert!(offset_of!(Storage, len) == addr::CAPACITY);
    let fields = addr::CAPACITY + size_of::<libc::socklen_t>();
    let align = align_of::<Storage>();
    assert!(size_of::<Storage>() == fields.div_ceil(align) * align);
};
