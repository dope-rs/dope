use crate::{ask, file};
use dope_manifold::desk::disk;

/// a part of a file, lent until the next question
pub struct Bytes;

impl<const JOBS: usize, const PAGE: usize> ask::Shape<file::Jobs<JOBS, PAGE>> for Bytes {
    type Up = ask::Bare;
    type View<'l> = &'l [u8];
    type Owned = Box<[u8]>;
    type Error = file::Fault;

    fn view(_: disk::Reply, bytes: &[u8]) -> Result<&[u8], file::Fault> {
        Ok(bytes)
    }

    fn to_owned(bytes: &[u8]) -> Result<Box<[u8]>, file::Fault> {
        Ok(bytes.into())
    }

    fn is_kept(&self) -> bool {
        false
    }
}
