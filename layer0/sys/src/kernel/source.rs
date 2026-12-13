use crate::kernel::sealed;

/// Native kernel outcomes retained without erasing their operation or payload.
pub trait Source {
    type Install<S: Copy + Eq>: Copy + Eq;
    type Returned: Copy + Eq;
    type Unmap: Copy + Eq;
    fn group() -> libc::gid_t {
        sealed::effective_group()
    }
}
