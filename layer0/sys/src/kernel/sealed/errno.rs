#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(transparent)]
pub(in crate::kernel) struct Errno(pub(in crate::kernel) crate::Positive);

impl Errno {
    pub(in crate::kernel) const EBADF: Self =
        Self(crate::Positive::fixed::<{ libc::EBADF as u64 }>());
    pub(in crate::kernel) const EFAULT: Self =
        Self(crate::Positive::fixed::<{ libc::EFAULT as u64 }>());

    pub(in crate::kernel) fn new(raw: libc::c_int) -> Option<Self> {
        use o3::proof::outcome::Diverge;
        match crate::Positive::try_new(raw) {
            Ok(code) => Some(Self(code)),
            Err(Diverge::Lesser(0)) => None,
            Err(Diverge::Lesser(value) | Diverge::Above(value)) => {
                use crate::kernel::raw::Native;
                Native::invalid(format_args!("errno {value}"))
            }
        }
    }
}

const _: () = {
    use crate::kernel::Error;
    use std::mem;
    assert!(mem::size_of::<Error>() == mem::size_of::<i32>());
    assert!(mem::size_of::<Errno>() == mem::size_of::<i32>());
    assert!(mem::size_of::<Option<Errno>>() == mem::size_of::<i32>());
    assert!(mem::size_of::<Result<(), Errno>>() == mem::size_of::<i32>());
};
