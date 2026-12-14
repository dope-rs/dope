use crate::conn::stream::state::streams::closed::storage::sealed::{
    index::{Index, RawIndex},
    node,
};
use crate::conn::stream::state::streams::closed::tree::path::{Path, Step};
use crate::conn::stream::state::streams::closed::{self, Row, half::Number, storage};
use o3::depot::array::{self, copy};
use std::{marker, mem::MaybeUninit};

#[derive(Clone, Copy)]
struct Split<'owner, L> {
    interval: node::Interval,
    right: Index<'owner, L>,
}

enum Place<'owner, L> {
    Complete,
    Split(Split<'owner, L>),
}

struct Candidate<'owner, L> {
    node: Index<'owner, L>,
    key: array::Index<{ closed::MAX_KEYS }>,
    interval: node::Interval,
}

impl<'owner, L> Candidate<'owner, L> {
    fn set_start(&self, edit: &mut Edit<'owner, L>, start: u64) -> Option<node::Set> {
        edit.node_mut(self.node)?.key_mut(self.key)?.start = start;
        Some(node::Set)
    }

    fn set_end(&self, edit: &mut Edit<'owner, L>, end: u64) -> Option<node::Set> {
        edit.node_mut(self.node)?.key_mut(self.key)?.end = end;
        Some(node::Set)
    }
}

pub(in crate::conn::stream::state::streams::closed) struct Edit<'owner, L> {
    prefix: &'owner mut u64,
    root: &'owner mut RawIndex,
    storage: &'owner mut storage::Pool,
    lane: marker::PhantomData<fn(L) -> L>,
}

impl<'owner, L: 'owner> Edit<'owner, L> {
    pub(in crate::conn::stream::state::streams::closed) const fn new(
        prefix: &'owner mut u64,
        root: &'owner mut RawIndex,
        storage: &'owner mut storage::Pool,
    ) -> Self {
        Self {
            prefix,
            root,
            storage,
            lane: marker::PhantomData,
        }
    }

    fn node(&self, index: Index<'owner, L>) -> Option<node::Node<&Row>> {
        self.storage.get(index.raw())
    }

    fn node_mut(&mut self, index: Index<'owner, L>) -> Option<node::Node<&mut Row>> {
        self.storage.get_mut(index.raw())
    }

    pub(in crate::conn::stream::state::streams::closed) fn insert(
        &mut self,
        number: Number,
    ) -> closed::Insertion {
        let value = number.get();
        if value < *self.prefix {
            return closed::Insertion::Present;
        }
        let next = number.next();
        let head = value == *self.prefix;
        if head && self.root.is_none() {
            *self.prefix = next;
            return closed::Insertion::Inserted;
        }
        let mut index = self.root.brand();
        let mut first = self.node_mut(index);
        if !head
            && let Some(root) = &mut first
            && root.is_leaf()
            && root.len() != 0
            && root.0.data.keys[0].start == next
        {
            root.0.data.keys[0].start = value;
            return closed::Insertion::Inserted;
        }
        let mut path = Path::new();
        let mut left = None;
        let mut right = None;
        if let Some(mut node) = first {
            let mut level = array::Index::at::<0>();
            loop {
                let search = node.search(value);
                path.record(level, index, search.gap());
                if let Some(key) = search.left() {
                    let interval = node.key(key);
                    left = Some(Candidate {
                        node: index,
                        key,
                        interval,
                    });
                }
                if let Some(key) = search.right() {
                    right = Some(Candidate {
                        node: index,
                        key,
                        interval: node.key(key),
                    });
                }
                if node.is_leaf() {
                    break;
                }
                let Some(deeper) = array::Index::new(level.index() + 1) else {
                    return closed::Insertion::Unavailable;
                };
                level = deeper;
                index = node.child(search.gap()).brand();
                let Some(child) = self.node_mut(index) else {
                    return closed::Insertion::Unavailable;
                };
                node = child;
            }
        } else if !index.raw().is_none() {
            return closed::Insertion::Unavailable;
        }
        if left.as_ref().is_some_and(|left| value < left.interval.end) {
            return closed::Insertion::Present;
        }
        let left = left.as_ref().filter(|left| left.interval.end == value);
        let right = right.as_ref().filter(|right| right.interval.start == next);
        if head {
            *self.prefix = if let Some(first) = right {
                if self.join(&path, None, first).is_none() {
                    return closed::Insertion::Unavailable;
                }
                first.interval.end
            } else {
                next
            };
            return closed::Insertion::Inserted;
        }

        let applied = match (left, right) {
            (Some(left), Some(right)) => self.join(&path, Some(left), right),
            (Some(left), None) => left.set_end(self, next),
            (None, Some(right)) => right.set_start(self, value),
            (None, None) => self.insert_span(
                &path,
                node::Interval {
                    start: value,
                    end: next,
                },
            ),
        };
        match applied {
            Some(_) => closed::Insertion::Inserted,
            None => closed::Insertion::Unavailable,
        }
    }

    fn join(
        &mut self,
        path: &Path<'owner, L>,
        left: Option<&Candidate<'owner, L>>,
        right: &Candidate<'owner, L>,
    ) -> Option<node::Set> {
        let mut steps = path.steps().rev();
        let leaf = steps.next()?;
        let (node, key, undo) = match left {
            Some(left) if right.node.raw() != leaf.node.raw() => {
                right.set_start(self, left.interval.start)?;
                (self.node_mut(leaf.node), left.key, Some(right))
            }
            Some(left) if left.node.raw() != leaf.node.raw() => {
                left.set_end(self, right.interval.end)?;
                (self.node_mut(leaf.node), right.key, Some(left))
            }
            left => {
                let mut node = self.node_mut(leaf.node)?;
                if let Some(left) = left {
                    node.key_mut(left.key)?.end = right.interval.end;
                }
                (Some(node), right.key, left)
            }
        };
        if let Some(mut node) = node
            && node.remove::<true>(key).is_some()
            && self.rebalance(leaf, steps).is_some()
        {
            return Some(node::Set);
        }
        if let Some(prior) = undo {
            *self.node_mut(prior.node)?.key_mut(prior.key)? = prior.interval;
        }
        None
    }

    fn insert_span(
        &mut self,
        path: &Path<'owner, L>,
        interval: node::Interval,
    ) -> Option<node::Set> {
        let leaves = self.leaves(path)?;
        let mut held = self.storage.reserve(&leaves)?;
        Self::apply(self.root, path, interval, &mut held)
    }

    fn apply(
        root: &mut RawIndex,
        path: &Path<'owner, L>,
        interval: node::Interval,
        held: &mut storage::Reserved<'_>,
    ) -> Option<node::Set> {
        if path.is_empty() {
            let (index, mut node) = held.take::<L>()?;
            node.0.data.keys[0] = interval;
            node.set_len(array::Index::at::<1>());
            *root = index.raw();
            return Some(node::Set);
        }

        let mut path = path.steps().rev();
        let leaf = path.next()?;
        let mut split = match Self::place(held, leaf.node, leaf.gap, interval, None)? {
            Place::Complete => return Some(node::Set),
            Place::Split(split) => split,
        };
        for step in path {
            match Self::place(held, step.node, step.gap, split.interval, Some(split.right))? {
                Place::Complete => return Some(node::Set),
                Place::Split(next) => split = next,
            }
        }
        Self::grow(root, held, split)
    }

    fn leaves(
        &self,
        path: &Path<'owner, L>,
    ) -> Option<copy::Vec<bool, { closed::MAX_LEVELS + 1 }>> {
        if path.is_empty() {
            return Some(copy::Vec::from_one(true));
        }
        let mut leaves = copy::Vec::new();
        for step in path.steps().rev() {
            let node = self.node(step.node)?;
            let len = node.len();
            if step.gap.index() > len {
                return None;
            }
            if leaves.is_empty() != node.is_leaf() {
                return None;
            }
            if len < closed::MAX_KEYS {
                return Some(leaves);
            }
            leaves.vacancy()?.insert(node.is_leaf());
        }
        leaves.vacancy()?.insert(false);
        Some(leaves)
    }

    fn place(
        held: &mut storage::Reserved<'_>,
        index: Index<'owner, L>,
        gap: array::Index<{ closed::MAX_CHILDREN }>,
        interval: node::Interval,
        right: Option<Index<'owner, L>>,
    ) -> Option<Place<'owner, L>> {
        let mut node = held.node_mut(index)?;
        let len = node.len();
        if node.is_leaf() == right.is_some() {
            return None;
        }
        if len < closed::MAX_KEYS {
            node.insert::<true>(gap, interval, right.map(Index::raw))?;
            return Some(Place::Complete);
        }
        let leaf = node.is_leaf();
        let mut keys = MaybeUninit::uninit();
        let keys = gap.insert(&node.0.data.keys, interval, &mut keys);
        let mut children = MaybeUninit::uninit();
        let children = match right {
            Some(right) => gap.next::<{ closed::MAX_CHILDREN + 1 }>().insert(
                &node.0.data.children,
                right.raw(),
                &mut children,
            ),
            None => children.write([RawIndex::NONE; closed::MAX_CHILDREN + 1]),
        };

        node.0.data.keys[..closed::MIN_KEYS].copy_from_slice(&keys[..closed::MIN_KEYS]);
        node.set_len(array::Index::at::<{ closed::MIN_KEYS }>());
        if !leaf {
            node.0.data.children[..closed::MIN_DEGREE]
                .copy_from_slice(&children[..closed::MIN_DEGREE]);
        }
        let (sibling, mut node) = held.take()?;
        node.0.data.keys[..closed::MIN_DEGREE].copy_from_slice(&keys[closed::MIN_DEGREE..]);
        node.set_len(array::Index::at::<{ closed::MIN_DEGREE }>());
        if !leaf {
            node.0.data.children[..=closed::MIN_DEGREE]
                .copy_from_slice(&children[closed::MIN_DEGREE..]);
        }
        Some(Place::Split(Split {
            interval: keys[closed::MIN_KEYS],
            right: sibling,
        }))
    }

    fn grow(
        root: &mut RawIndex,
        held: &mut storage::Reserved<'_>,
        split: Split<'owner, L>,
    ) -> Option<node::Set> {
        let old: Index<'owner, L> = root.brand();
        let (index, mut node) = held.take::<L>()?;
        node.0.data.keys[0] = split.interval;
        node.0.data.children[0] = old.raw();
        node.0.data.children[1] = split.right.raw();
        node.set_len(array::Index::at::<1>());
        *root = index.raw();
        Some(node::Set)
    }

    fn rebalance(
        &mut self,
        mut child: Step<'owner, L>,
        path: impl Iterator<Item = Step<'owner, L>>,
    ) -> Option<node::Set> {
        for parent in path {
            let index = child.node;
            let node = self.node(index)?;
            if node.len() >= closed::MIN_KEYS {
                return Some(node::Set);
            }
            let leaf = node.is_leaf();
            let at = parent.gap;
            let owner = parent.node;
            let node = self.node(owner)?;
            let left = node.left(at);
            let right = node.right(at);
            if let Some((left, key_at)) = left {
                let left = left.brand();
                let peer = self.node(left)?;
                let end = peer.end();
                if end.index() > closed::MIN_KEYS {
                    let pivot = node.key(key_at);
                    if leaf != peer.is_leaf() {
                        return None;
                    }
                    let last = end.previous()?;
                    let key = peer.key(last);
                    let branch = peer.child(end);

                    let mut node = self.node_mut(index)?;
                    node.insert::<false>(
                        array::Index::<{ closed::MAX_CHILDREN }>::at::<0>(),
                        pivot,
                        (!leaf).then_some(branch),
                    )?;
                    *self.node_mut(owner)?.key_mut(key_at)? = key;
                    self.node_mut(left)?.set_len(last.widen());
                    return Some(node::Set);
                }
            }
            if let Some((right, key_at)) = right {
                let right = right.brand();
                let peer = self.node(right)?;
                if peer.len() > closed::MIN_KEYS {
                    let pivot = node.key(key_at);
                    if leaf != peer.is_leaf() {
                        return None;
                    }
                    let first = array::Index::<{ closed::MAX_KEYS }>::at::<0>();
                    let key = peer.key(first);
                    let branch = peer.child(array::Index::<{ closed::MAX_CHILDREN }>::at::<0>());

                    let mut node = self.node_mut(index)?;
                    node.insert::<true>(node.end(), pivot, (!leaf).then_some(branch))?;
                    *self.node_mut(owner)?.key_mut(key_at)? = key;
                    let mut node = self.node_mut(right)?;
                    node.remove::<false>(first)?;
                    return Some(node::Set);
                }
            }
            if let Some((_, key)) = left {
                self.merge(owner, key.widen())?;
            } else if right.is_some() {
                self.merge(owner, at)?;
            } else {
                return None;
            }
            child = parent;
        }
        let root = child.node;
        let node = self.node(root)?;
        if node.len() == 0 {
            *self.root = if node.is_leaf() {
                RawIndex::NONE
            } else {
                node.child(array::Index::<{ closed::MAX_CHILDREN }>::at::<0>())
            };
            self.storage.remove(root.raw())?;
        }
        Some(node::Set)
    }

    fn merge(
        &mut self,
        parent: Index<'owner, L>,
        gap: array::Index<{ closed::MAX_CHILDREN }>,
    ) -> Option<node::Set> {
        let node = self.node(parent)?;
        let (right, key_at) = node.right(gap)?;
        let left = node.child(gap);
        let pivot = node.key(key_at);
        self.storage.merge(left, right, pivot)?;
        self.node_mut(parent)?.remove::<true>(key_at)?;
        self.storage.remove(right)?;
        Some(node::Set)
    }
}
