use crate::{Count, reactor::retry::Context};
use dope_sys::Errno;

pub trait Complete<C: Context>: Sized {
    fn sent(key: C::Key, result: Result<Count, Errno>) -> Self;
    fn connected(key: C::Key, result: Result<(), Errno>) -> Self;
}
