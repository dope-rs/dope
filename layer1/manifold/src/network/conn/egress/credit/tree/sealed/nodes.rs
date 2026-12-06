use std::{marker::PhantomData, mem::MaybeUninit, ptr::NonNull};

use dope_net::link::egress::lane;

use crate::network::conn::egress::credit::tree::{Index, Node};

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub(in crate::network::conn::egress::credit) struct Waiting(
    pub(in crate::network::conn::egress::credit::tree) Index,
);

impl Waiting {
    pub(in crate::network::conn::egress::credit) const fn lane(self) -> lane::Lane {
        lane::Lane::at(self.0.0)
    }

    pub(in crate::network::conn::egress::credit) const fn offset(self) -> usize {
        self.0.offset()
    }

    /// The record at this index must be waiting in its original tree.
    pub(in crate::network::conn::egress::credit) const unsafe fn linked(index: Index) -> Self {
        Self(index)
    }
}

pub(in crate::network::conn::egress::credit) struct Nodes<'a> {
    base: NonNull<MaybeUninit<Node>>,
    borrow: PhantomData<&'a mut [MaybeUninit<Node>]>,
}

impl<'a> Nodes<'a> {
    /// Use the plane with its original tree and its admitted indices.
    pub(in crate::network::conn::egress::credit) unsafe fn new(
        plane: &'a mut [MaybeUninit<Node>],
    ) -> Self {
        Self {
            base: NonNull::from(plane).cast(),
            borrow: PhantomData,
        }
    }

    pub(in crate::network::conn::egress::credit::tree) fn write(
        &mut self,
        index: Index,
        node: Node,
    ) {
        // SAFETY: the admitted lane has a slot in this plane; Node has no destructor.
        unsafe { self.base.add(index.offset()).write(MaybeUninit::new(node)) };
    }

    pub(in crate::network::conn::egress::credit::tree) fn get(&self, index: Index) -> &Node {
        // SAFETY: insert writes the node before publishing any root or link to it.
        unsafe { self.base.cast::<Node>().add(index.offset()).as_ref() }
    }

    pub(in crate::network::conn::egress::credit::tree) fn get_mut(
        &mut self,
        index: Index,
    ) -> &mut Node {
        // SAFETY: edits hold this plane exclusively and select an initialized tree member.
        unsafe { self.base.cast::<Node>().add(index.offset()).as_mut() }
    }
}

const _: () = assert!(!std::mem::needs_drop::<Node>());
