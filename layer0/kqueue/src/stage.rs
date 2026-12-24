use dope_sys::kernel;

pub(crate) const FLAGS: libc::c_int = libc::O_EXEC | libc::O_RDWR | libc::O_CLOEXEC;
const PREFIX: &str = ".dope-stage-";

pub(crate) fn name() -> Result<std::ffi::CString, kernel::Error> {
    use dope_sys::System;
    use std::num::NonZeroU8;
    let mut random = [0; 24];
    System::fill(&mut random)?;
    let letters = random.map(|byte| b'a' + byte % 26);
    let name = PREFIX.bytes().chain(letters);
    let name: Vec<_> = name.filter_map(NonZeroU8::new).collect();
    Ok(name.into())
}

pub(crate) fn is_own(path: &std::ffi::CStr) -> bool {
    let name = path.to_bytes().rsplit(|&byte| byte == b'/').next();
    name.is_some_and(|name| name.starts_with(PREFIX.as_bytes()))
}
