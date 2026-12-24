use dope::file;
use dope_manifold::desk::{self, disk};

/// the reply of the disk, besides bytes
pub trait Given: Sized {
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

impl Given for file::File {
    fn take(reply: disk::Reply) -> Result<Self, desk::Miss> {
        match reply {
            disk::Reply::File(own) => Ok(own),
            _ => Err(desk::Miss::Lost),
        }
    }
}
