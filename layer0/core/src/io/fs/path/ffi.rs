use o3::{alloc, alloc::BoxSliceExt as _, mem::Rejected};

use crate::io::fs::{
    self, Dir, open,
    path::{Component, ConcatError, MAX_COMPONENT_BYTES, Name, Relative, RelativeOpenError},
};

pub(super) fn copy(base: &[u8], suffix: &[u8]) -> Result<Box<std::ffi::CStr>, alloc::Error> {
    let bytes = copy_bytes(base, suffix)?;
    // SAFETY: the calling path constructors admit NUL-free components.
    Ok(unsafe { from_vec(bytes) })
}

pub(super) fn concat(
    base: Component<'_>,
    suffix: Component<'_>,
) -> Result<Box<std::ffi::CStr>, ConcatError> {
    let bytes = try_join(base.bytes, base.bytes.len(), suffix.bytes)?;
    // SAFETY: both components are NUL-free and the copy added the terminator.
    Ok(unsafe { from_vec(bytes) })
}

pub(super) fn open<T: Name>(
    mut relative: Relative<T>,
    dir: &Dir,
    suffix: Option<Component<'_>>,
    options: open::Options,
) -> Result<fs::raw::OpenRequest, Rejected<Relative<T>, RelativeOpenError>> {
    let suffix = suffix.map_or(&[][..], |part| part.bytes);
    let length = usize::from(relative.leaf_len.get()) + suffix.len();
    if length > MAX_COMPONENT_BYTES {
        let cause = RelativeOpenError::Length {
            length,
            limit: MAX_COMPONENT_BYTES,
        };
        return Err(Rejected::new(relative, cause));
    }
    let base_len = relative.bytes.as_ref().len();
    let bytes = match relative.bytes.try_join(suffix) {
        Ok(bytes) => bytes,
        Err(cause) => {
            return Err(Rejected::new(
                relative,
                RelativeOpenError::Allocation(cause),
            ));
        }
    };
    let dir = match dir.try_retain() {
        Ok(dir) => dir,
        Err(cause) => {
            relative.bytes = relative.bytes.restore(bytes, base_len);
            return Err(Rejected::new(relative, RelativeOpenError::Retain(cause)));
        }
    };
    // SAFETY: the admitted relative path and suffix are NUL-free, and the copy added a terminator.
    Ok(unsafe { fs::raw::OpenRequest::at::<true>(dir, bytes, options, suffix.len() as u8) })
}

/// # Safety
/// The bytes have one terminating NUL and no interior NUL.
pub(in crate::io::fs) unsafe fn from_vec(bytes: Vec<u8>) -> Box<std::ffi::CStr> {
    let name = unsafe { std::ffi::CString::from_vec_with_nul_unchecked(bytes) };
    name.into_boxed_c_str()
}

fn try_join(base: &[u8], leaf_len: usize, suffix: &[u8]) -> Result<Vec<u8>, ConcatError> {
    let length = leaf_len + suffix.len();
    if length > MAX_COMPONENT_BYTES {
        return Err(ConcatError::Length {
            length,
            limit: MAX_COMPONENT_BYTES,
        });
    }
    copy_bytes(base, suffix).map_err(ConcatError::Allocation)
}

pub(super) fn copy_bytes(base: &[u8], suffix: &[u8]) -> Result<Vec<u8>, alloc::Error> {
    let len = base.len() + suffix.len() + 1;
    let mut bytes = Box::<[u8]>::try_uninit(len)?;
    let (head, rest) = bytes.split_at_mut(base.len());
    let (tail, end) = rest.split_at_mut(suffix.len());
    head.write_copy_of_slice(base);
    tail.write_copy_of_slice(suffix);
    end[0].write(0);
    // SAFETY: the two copies and the terminator initialized the entire allocation.
    Ok(unsafe { bytes.assume_init() }.into_vec())
}
