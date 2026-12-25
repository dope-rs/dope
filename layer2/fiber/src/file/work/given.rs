use dope_manifold::desk::{self, disk};

/// the reply of the disk, besides bytes
pub(crate) trait Given: Sized {
    /// whether it was more than a look: then it is seen through, whoever leaves
    const KEPT: bool = true;

    fn take(reply: disk::Reply) -> Result<Self, desk::Miss>;
}

impl Given for () {
    fn take(reply: disk::Reply) -> Result<(), desk::Miss> {
        match reply {
            disk::Reply::Done => Ok(()),
            _ => Err(desk::Miss::Lost),
        }
    }
}

impl Given for dope::file::File {
    fn take(reply: disk::Reply) -> Result<Self, desk::Miss> {
        match reply {
            disk::Reply::File(own) => Ok(own),
            _ => Err(desk::Miss::Lost),
        }
    }
}

impl Given for dope_sys::file::Facts {
    const KEPT: bool = false;

    fn take(reply: disk::Reply) -> Result<Self, desk::Miss> {
        match reply {
            disk::Reply::Facts(facts) => Ok(*facts),
            _ => Err(desk::Miss::Lost),
        }
    }
}
