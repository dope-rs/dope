use dope_net::link::egress::data::position;

use index::Index;

pub(crate) mod index;
pub(crate) mod raw;

pub(crate) struct Taken<'a, 'd, T, K: Copy, P: position::State> {
    index: Index<'d>,
    node: &'a raw::Node<'d, T, K, P>,
}

impl<'a, 'd, T, K: Copy, P: position::State> Taken<'a, 'd, T, K, P> {
    pub(crate) fn into_parts(self) -> (Index<'d>, &'a raw::Node<'d, T, K, P>) {
        (self.index, self.node)
    }
}
