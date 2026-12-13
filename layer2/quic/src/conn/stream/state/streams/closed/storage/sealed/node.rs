use crate::conn::stream::state::streams::closed::storage::sealed::index::RawIndex;
use crate::conn::stream::state::streams::closed::{self, Row};
use o3::depot::array;
use std::ops::Deref;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::conn::stream::state::streams::closed) struct Interval {
    pub(in crate::conn::stream::state::streams::closed) start: u64,
    pub(in crate::conn::stream::state::streams::closed) end: u64,
}

impl AsRef<u64> for Interval {
    fn as_ref(&self) -> &u64 {
        &self.start
    }
}

type Gap = array::Index<{ closed::MAX_CHILDREN }>;

type Key = array::Index<{ closed::MAX_KEYS }>;

#[derive(Clone, Copy)]
pub(in crate::conn::stream::state::streams::closed) struct Search {
    gap: Gap,
    left: Option<Key>,
    right: Option<Key>,
}

type Len = Gap;

pub(in crate::conn::stream::state::streams::closed) struct Set;

impl Search {
    pub(in crate::conn::stream::state::streams::closed) const fn gap(self) -> Gap {
        self.gap
    }

    pub(in crate::conn::stream::state::streams::closed) const fn left(self) -> Option<Key> {
        self.left
    }

    pub(in crate::conn::stream::state::streams::closed) const fn right(self) -> Option<Key> {
        self.right
    }
}

pub(in crate::conn::stream::state::streams::closed) struct Data {
    pub(in crate::conn::stream::state::streams::closed) keys: [Interval; closed::MAX_KEYS],
    pub(in crate::conn::stream::state::streams::closed) children: [RawIndex; closed::MAX_CHILDREN],
}

pub(in crate::conn::stream::state::streams::closed) struct Head {
    len: Len,
    leaf: bool,
}

impl From<bool> for Data {
    fn from(_: bool) -> Self {
        Self {
            keys: [Interval::default(); closed::MAX_KEYS],
            children: [RawIndex::NONE; closed::MAX_CHILDREN],
        }
    }
}

impl From<bool> for Head {
    fn from(leaf: bool) -> Self {
        Self {
            len: Len::at::<0>(),
            leaf,
        }
    }
}

pub(in crate::conn::stream::state::streams::closed) struct Node<R>(
    pub(in crate::conn::stream::state::streams::closed) R,
);

impl<R: Deref<Target = Row>> Node<R> {
    pub(in crate::conn::stream::state::streams::closed) fn len(&self) -> usize {
        self.0.head.len.index()
    }

    pub(in crate::conn::stream::state::streams::closed) fn is_leaf(&self) -> bool {
        self.0.head.leaf
    }

    pub(in crate::conn::stream::state::streams::closed) fn search(&self, start: u64) -> Search {
        let row = &*self.0;
        let len = row.head.len;
        let gap = len.upper(&row.data.keys, &start);
        let at = gap.index();
        Search {
            gap,
            left: gap.previous(),
            right: if at < len.index() { Key::new(at) } else { None },
        }
    }

    pub(in crate::conn::stream::state::streams::closed) fn end(&self) -> Gap {
        self.0.head.len
    }

    pub(in crate::conn::stream::state::streams::closed) fn left(
        &self,
        gap: Gap,
    ) -> Option<(RawIndex, Key)> {
        let key = gap.previous()?;
        Some((self.child(key.widen()), key))
    }

    pub(in crate::conn::stream::state::streams::closed) fn right(
        &self,
        gap: Gap,
    ) -> Option<(RawIndex, Key)> {
        let at = gap.index();
        if at >= self.len() {
            return None;
        }
        let key = Key::new(at)?;
        Some((self.child(key.next()), key))
    }

    pub(in crate::conn::stream::state::streams::closed) fn key(&self, key: Key) -> Interval {
        *key.get(&self.0.data.keys)
    }

    pub(in crate::conn::stream::state::streams::closed) fn child(&self, gap: Gap) -> RawIndex {
        *gap.get(&self.0.data.children)
    }
}

impl Node<&mut Row> {
    pub(in crate::conn::stream::state::streams::closed) fn set_len(&mut self, len: Len) {
        self.0.head.len = len;
    }

    pub(in crate::conn::stream::state::streams::closed) fn key_mut(
        &mut self,
        key: Key,
    ) -> Option<&mut Interval> {
        if key.index() >= self.len() {
            return None;
        }
        Some(key.get_mut(&mut self.0.data.keys))
    }

    /// Admits the gap and growth once while retaining this exact mutable node.
    pub(in crate::conn::stream::state::streams::closed) fn insert<const RIGHT: bool>(
        &mut self,
        gap: Gap,
        interval: Interval,
        child: Option<RawIndex>,
    ) -> Option<Set> {
        let at = gap.index();
        let len = self.len();
        if at > len || self.is_leaf() == child.is_some() {
            return None;
        }
        let next = Len::new(len + 1)?;
        self.0.data.keys.copy_within(at..len, at + 1);
        self.0.data.keys[at] = interval;
        if let Some(child) = child {
            let at = at + usize::from(RIGHT);
            self.0.data.children.copy_within(at..len + 1, at + 1);
            self.0.data.children[at] = child;
        }
        self.0.head.len = next;
        Some(Set)
    }

    /// Removes one admitted key and its matching child from this same owner.
    pub(in crate::conn::stream::state::streams::closed) fn remove<const RIGHT: bool>(
        &mut self,
        key: Key,
    ) -> Option<Set> {
        let at = key.index();
        let len = self.len();
        if at >= len {
            return None;
        }
        let next = Len::new(len - 1)?;
        self.0.data.keys.copy_within(at + 1..len, at);
        if !self.is_leaf() {
            let at = at + usize::from(RIGHT);
            self.0.data.children.copy_within(at + 1..len + 1, at);
        }
        self.0.head.len = next;
        Some(Set)
    }

    /// Appends the live sibling held under a disjoint pool borrow.
    pub(in crate::conn::stream::state::streams::closed) fn append(
        &mut self,
        pivot: Interval,
        peer: &Self,
    ) -> Option<Set> {
        let len = self.len();
        let count = peer.len();
        let total = len + count + 1;
        if self.is_leaf() != peer.is_leaf() {
            return None;
        }
        let next = Len::new(total)?;
        self.0.data.keys[len] = pivot;
        self.0.data.keys[len + 1..total].copy_from_slice(&peer.0.data.keys[..count]);
        if !self.is_leaf() {
            self.0.data.children[len + 1..total + 1]
                .copy_from_slice(&peer.0.data.children[..count + 1]);
        }
        self.0.head.len = next;
        Some(Set)
    }
}

const _: () = {
    assert!(std::mem::size_of::<Interval>() == 2 * std::mem::size_of::<u64>());
    assert!(std::mem::size_of::<Gap>() == std::mem::size_of::<u8>());
    assert!(std::mem::size_of::<Key>() == std::mem::size_of::<u8>());
    assert!(std::mem::size_of::<Len>() == std::mem::size_of::<u8>());
    assert!(std::mem::size_of::<Row>() == 280);
    assert!(closed::MAX_KEYS <= u8::MAX as usize);
};
