use std::{num::NonZero, ptr};

use dope_sys::{Errno, kernel};

use crate::{
    Backend,
    reactor::mappings::{Buffer, Region, Unmap},
};

pub(super) fn map<const FLAGS: libc::c_int>(
    bytes: NonZero<usize>,
) -> Result<*mut libc::c_void, Errno> {
    const { assert!(FLAGS & !libc::MAP_NORESERVE == 0) };
    // SAFETY: mmap validates this nonempty anonymous mapping request.
    let addr = unsafe {
        libc::mmap(
            ptr::null_mut(),
            bytes.get(),
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS | FLAGS,
            -1,
            0,
        )
    };
    if addr == libc::MAP_FAILED {
        // SAFETY: mmap just failed on this thread.
        Err(unsafe { kernel::raw::Code::last::<Backend>().into() })
    } else {
        Ok(addr)
    }
}

pub(super) fn populate<T>(buffer: &mut Buffer<T>) -> Result<(), Errno> {
    // SAFETY: the unpublished buffer owns the full writable region. madvise returns 0 or -1.
    unsafe {
        kernel::raw::Status::new(libc::madvise(
            buffer.ptr.as_ptr().cast(),
            buffer.bytes.get(),
            libc::MADV_POPULATE_WRITE,
        ))
        .try_zero::<Backend, Errno>()
    }
}

pub(super) fn release(region: Region) -> Result<(), Unmap> {
    // SAFETY: region owns this complete live mapping, including a successful null address.
    let status = unsafe {
        kernel::raw::Status::new(libc::munmap(region.ptr, region.bytes.get()))
            .try_zero::<Backend, Errno>()
    };
    status.map_err(|cause| Unmap { region, cause })
}
