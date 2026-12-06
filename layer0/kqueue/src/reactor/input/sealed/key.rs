use crate::reactor::input::Kind;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Key {
    pub(in crate::reactor::input) key: usize,
    pub(in crate::reactor::input) kind: Kind,
}
