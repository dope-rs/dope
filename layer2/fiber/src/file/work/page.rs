use crate::{ask, file};
use dope_manifold::desk::disk;

/// a question that is answered with a page of bytes, lent until the next one
pub struct Page;

impl ask::Shape<file::Pool> for Page {
    type Up = ask::Bare;
    type View<'l> = &'l [u8];
    type Owned = Vec<u8>;
    type Error = file::Fault;

    fn view(_: disk::Reply, bytes: &[u8]) -> Result<&[u8], file::Fault> {
        Ok(bytes)
    }

    fn to_owned(bytes: &[u8]) -> Result<Vec<u8>, file::Fault> {
        Ok(bytes.into())
    }

    fn is_kept(&self) -> bool {
        false
    }
}
