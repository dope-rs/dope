use std::mem;

use dope_sys::io::file;

#[repr(C)]
pub struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}

impl OpenHow {
    pub const fn beneath<const NO_SYMLINKS: bool>(flags: file::Open, mode: file::Mode) -> Self {
        let links = if NO_SYMLINKS {
            libc::RESOLVE_NO_SYMLINKS
        } else {
            libc::RESOLVE_NO_MAGICLINKS
        };
        Self {
            flags: flags.raw() as u32 as u64,
            mode: mode.raw() as u64,
            resolve: libc::RESOLVE_BENEATH | links,
        }
    }
}

const _: () = {
    assert!(mem::size_of::<OpenHow>() == 24);
    assert!(mem::align_of::<OpenHow>() == 8);
};
