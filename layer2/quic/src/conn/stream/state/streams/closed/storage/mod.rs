use crate::conn::stream::state::streams::closed::storage::sealed::index::{Index, RawIndex};
use crate::conn::stream::state::streams::closed::storage::sealed::node;
use crate::conn::stream::state::streams::closed::{self, Row};
use o3::{
    alloc,
    depot::{arena::linked, array::copy},
};
use std::mem;

pub(super) mod sealed;

pub(super) struct Reserved<'pool>(
    linked::Batch<'pool, node::Head, node::Data, { closed::MAX_LEVELS + 1 }>,
);

impl Reserved<'_> {
    pub(super) fn take<'owner, L>(&mut self) -> Option<(Index<'owner, L>, node::Node<&mut Row>)> {
        let (index, node) = self.0.take()?;
        Some((RawIndex::new(Some(index)).brand(), node::Node(node)))
    }

    pub(super) fn node_mut<L>(&mut self, index: Index<'_, L>) -> Option<node::Node<&mut Row>> {
        self.0.get_mut(index.raw().get()?).map(node::Node)
    }
}

pub(super) struct Pool(linked::Fixed<node::Head, node::Data>);

impl Pool {
    pub(in crate::conn::stream::state::streams::closed) fn try_new(
        plan: closed::Plan,
    ) -> Result<Self, alloc::Error> {
        Ok(Self(linked::Fixed::try_new(plan.capacity())?))
    }

    pub(in crate::conn::stream::state::streams::closed) fn reserve(
        &mut self,
        leaves: &copy::Vec<bool, { closed::MAX_LEVELS + 1 }>,
    ) -> Option<Reserved<'_>> {
        self.0.reserve(leaves).map(Reserved)
    }

    pub(in crate::conn::stream::state::streams::closed) fn get(
        &self,
        index: RawIndex,
    ) -> Option<node::Node<&Row>> {
        self.0.get(index.get()?).map(node::Node)
    }

    pub(in crate::conn::stream::state::streams::closed) fn get_mut(
        &mut self,
        index: RawIndex,
    ) -> Option<node::Node<&mut Row>> {
        self.0.get_mut(index.get()?).map(node::Node)
    }

    pub(in crate::conn::stream::state::streams::closed) fn merge(
        &mut self,
        left: RawIndex,
        right: RawIndex,
        pivot: node::Interval,
    ) -> Option<node::Set> {
        let [dst, src] = self.0.pair_mut([left.get()?, right.get()?])?;
        node::Node(dst).append(pivot, &node::Node(src))
    }

    pub(in crate::conn::stream::state::streams::closed) fn remove(
        &mut self,
        index: RawIndex,
    ) -> Option<linked::Released> {
        self.0.remove(index.get()?)
    }
}

const _: () = {
    assert!(!mem::needs_drop::<Row>());
    assert!(mem::size_of::<Pool>() == mem::size_of::<usize>() + 8);
};
