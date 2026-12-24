use crate::kernel;
use std::ptr;

/// an anonymous zeroed mapping, unmapped on drop
pub struct Memory {
    base: ptr::NonNull<u8>,
    len: usize,
}

impl Memory {
    pub fn reserve(len: usize) -> Result<Self, kernel::Error> {
        use libc::{MAP_ANONYMOUS, MAP_NORESERVE, MAP_PRIVATE};
        let plain = MAP_PRIVATE | MAP_ANONYMOUS;
        Self::map(len, plain).or_else(|_beyond| Self::map(len, plain | MAP_NORESERVE))
    }

    fn map(len: usize, flags: libc::c_int) -> Result<Self, kernel::Error> {
        // SAFETY: a private mapping at no fixed address replaces nothing
        unsafe {
            use libc::{MAP_FAILED, PROT_READ, PROT_WRITE, mmap};
            use std::ptr::null_mut;
            let base = mmap(null_mut(), len, PROT_READ | PROT_WRITE, flags, -1, 0);
            if base == MAP_FAILED {
                return Err(kernel::raw::Native::last());
            }
            Ok(Self {
                base: ptr::NonNull::new_unchecked(base.cast()),
                len,
            })
        }
    }

    pub const fn base(&self) -> ptr::NonNull<u8> {
        self.base
    }

    /// whether it has exactly `size` bytes
    pub const fn fits(&self, size: usize) -> bool {
        self.len == size
    }
}

impl Drop for Memory {
    fn drop(&mut self) {
        // SAFETY: the only owner unmaps the whole mapping once
        unsafe {
            use libc::munmap;
            kernel::raw::Native::must(munmap(self.base.as_ptr().cast(), self.len));
        }
    }
}
