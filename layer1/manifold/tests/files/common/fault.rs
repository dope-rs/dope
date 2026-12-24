use dope_manifold::desk;
use dope_sys::file;
use std::fmt;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Fault {
    Miss(desk::Miss),
    File(file::Open),
}

impl fmt::Display for Fault {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

impl From<desk::Miss> for Fault {
    fn from(miss: desk::Miss) -> Self {
        Self::Miss(miss)
    }
}

impl From<file::Open> for Fault {
    fn from(cause: file::Open) -> Self {
        Self::File(cause)
    }
}
