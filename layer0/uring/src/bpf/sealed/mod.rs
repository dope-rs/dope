use crate::Backend;
use dope_sys::{Errno, kernel};
use std::{
    mem::size_of,
    num::NonZero,
    os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd, RawFd},
    ptr,
};

pub(super) mod link;
pub(super) mod map;

const PROG_LOAD: u32 = 5;
const PROG_TEST_RUN: u32 = 10;

#[repr(C)]
struct Load {
    kind: u32,
    count: u32,
    instructions: *const u8,
    license: *const libc::c_char,
    log_and_version: [u32; 5],
    flags: u32,
    device: [u32; 5],
    attach: u32,
}

fn load(text: &[u8], kind: u32, attach: u32, flags: u32) -> Result<OwnedFd, Errno> {
    let (insns, rest) = text.as_chunks::<8>();
    if !rest.is_empty() {
        return Err(Errno::INVALID_ARGUMENT);
    }
    let attr = Load {
        kind,
        count: length(insns.len())?,
        instructions: text.as_ptr(),
        license: c"GPL".as_ptr(),
        log_and_version: [0; 5],
        flags,
        device: [0; 5],
        attach,
    };
    // SAFETY: The entire instruction sequence and C license stay readable
    // until the verifier has consumed the load request.
    unsafe { create(PROG_LOAD, &attr) }
}

unsafe fn create<A>(command: u32, attr: &A) -> Result<OwnedFd, Errno> {
    // SAFETY: Each caller supplies the command's initialized input prefix and
    // live pointees. These commands return a new descriptor or -1 with errno.
    unsafe {
        let raw = libc::syscall(libc::SYS_bpf, command, ptr::from_ref(attr), size_of::<A>());
        let value = kernel::raw::Status::new(raw as RawFd).try_value::<Backend, Errno>()?;
        Ok(OwnedFd::from_raw_fd(value.get()))
    }
}

unsafe fn status(value: libc::c_long) -> Result<(), Errno> {
    // SAFETY: The calling status operation returned zero or -1 with unchanged errno.
    unsafe { kernel::raw::Status::new(value as i32).try_zero::<Backend, Errno>() }
}

fn length(size: usize) -> Result<u32, Errno> {
    u32::try_from(size).map_err(|_cause| Errno::MESSAGE_TOO_LONG)
}

fn run(fd: &OwnedFd, context: &mut [u8]) -> Result<Option<NonZero<i32>>, Errno> {
    let mut attr = Run {
        program: fd.as_raw_fd(),
        result: 0,
        data_and_timing: [0; 8],
        input: length(context.len())?,
        output: 0,
        context: context.as_mut_ptr(),
    };
    // SAFETY: The program has the exclusive context extent through return.
    // Both the input context and result field are writable.
    unsafe {
        status(libc::syscall(
            libc::SYS_bpf,
            PROG_TEST_RUN,
            &mut attr,
            size_of::<Run>(),
        ))
    }?;
    Ok(NonZero::new(attr.result))
}

const _: () = {
    assert!(size_of::<Load>() == 72);
    assert!(size_of::<Run>() == 56);
};

#[repr(C)]
struct Run {
    program: RawFd,
    result: i32,
    data_and_timing: [u32; 8],
    input: u32,
    output: u32,
    context: *mut u8,
}
