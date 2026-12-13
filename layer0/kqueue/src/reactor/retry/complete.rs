use crate::reactor::retry::Context;
use dope_sys::io::reactor::complete;

pub trait Complete<C: Context>: complete::Event<Key = C::Key> {
    fn sent(key: C::Key, result: C::Outcome) -> Self;
    fn connected(key: C::Key, result: C::Unit) -> Self;
}
