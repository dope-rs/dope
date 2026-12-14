use o3::depot::array;
use std::mem;

use crate::conn::stream::state::streams::closed;
use crate::conn::stream::state::streams::closed::storage::sealed::index::Index;

pub(super) struct Step<'owner, L> {
    pub(super) node: Index<'owner, L>,
    pub(super) gap: array::Index<{ closed::MAX_CHILDREN }>,
}

pub(super) struct Path<'owner, L> {
    nodes: [Index<'owner, L>; closed::MAX_LEVELS],
    gaps: [array::Index<{ closed::MAX_CHILDREN }>; closed::MAX_LEVELS],
    len: u8,
}

impl<'owner, L> Path<'owner, L> {
    pub(super) const fn new() -> Self {
        Self {
            nodes: [Index::NONE; closed::MAX_LEVELS],
            gaps: [array::Index::<{ closed::MAX_CHILDREN }>::at::<0>(); closed::MAX_LEVELS],
            len: 0,
        }
    }

    pub(super) fn record(
        &mut self,
        level: array::Index<{ closed::MAX_LEVELS }>,
        node: Index<'owner, L>,
        gap: array::Index<{ closed::MAX_CHILDREN }>,
    ) {
        *level.get_mut(&mut self.nodes) = node;
        *level.get_mut(&mut self.gaps) = gap;
        self.len = level.index() as u8 + 1;
    }

    pub(super) const fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub(super) fn steps(&self) -> impl DoubleEndedIterator<Item = Step<'owner, L>> {
        array::Index::<{ closed::MAX_LEVELS }>::iter()
            .take(self.len as usize)
            .map(move |index| Step {
                node: *index.get(&self.nodes),
                gap: *index.get(&self.gaps),
            })
    }
}

const _: () = {
    assert!(closed::MAX_LEVELS <= u8::MAX as usize);
    assert!(mem::size_of::<Path<'static, ()>>() == 20);
};
