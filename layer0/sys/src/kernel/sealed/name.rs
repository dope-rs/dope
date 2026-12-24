use std::{marker, ptr};

/// a NUL-terminated name, lent for one call
#[derive(Clone, Copy)]
#[repr(transparent)]
pub(crate) struct Name<'a>(
    ptr::NonNull<libc::c_char>,
    marker::PhantomData<&'a std::ffi::CStr>,
);

impl<'a> From<&'a std::ffi::CStr> for Name<'a> {
    fn from(name: &'a std::ffi::CStr) -> Self {
        let bytes = ptr::NonNull::from(name.to_bytes_with_nul());
        Self(bytes.cast(), marker::PhantomData)
    }
}
