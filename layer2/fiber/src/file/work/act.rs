use crate::{ask, file};
use dope_manifold::desk::disk;
use std::marker;

/// a question without bytes
pub(crate) struct Act<T>(pub(in crate::file) marker::PhantomData<T>);

impl<T: file::Given> ask::Shape<file::Pool> for Act<T> {
    type Up = ask::Bare;
    type View<'l> = T;
    type Owned = T;
    type Error = file::Fault;

    fn view(reply: disk::Reply, _: &[u8]) -> Result<T, file::Fault> {
        Ok(T::take(reply)?)
    }

    fn to_owned(value: T) -> Result<T, file::Fault> {
        Ok(value)
    }

    fn is_kept(&self) -> bool {
        T::KEPT
    }
}
