use std::{cell, mem::MaybeUninit, num, ops};

use dope_core::io::transfer;
use dope_net::link::egress::{
    Entries, Geometry,
    data::{self, position},
};
use o3::{
    alloc::{self, array},
    base::cell::region,
    depot,
    depot::arena::linked::fifo::ends,
    mem::slot,
};

use crate::network::conn::egress::{
    credit, metadata,
    metadata::pool::store::{Taken, index::Index},
    reserve::demand,
};

#[repr(C)]
pub(crate) struct Cell<'d, T, K: Copy, P: position::State> {
    pub(crate) value: MaybeUninit<(T, MaybeUninit<K>)>,
    pub(crate) position: MaybeUninit<P>,
    geometry: MaybeUninit<Geometry>,
    pub(crate) next: Option<Index<'d>>,
    pub(crate) remaining: transfer::Len,
}

impl<T, K: Copy, P: position::State> Unpin for Cell<'_, T, K, P> {}

impl<'d, T, K: Copy, P: position::State> Cell<'d, T, K, P> {
    pub(super) const fn vacant(next: Option<Index<'d>>) -> Self {
        Self {
            value: MaybeUninit::uninit(),
            position: MaybeUninit::uninit(),
            geometry: MaybeUninit::uninit(),
            next,
            remaining: transfer::Len::ZERO,
        }
    }

    pub(crate) fn initialize(&mut self, geometry: Geometry) {
        self.position.write(P::default());
        self.geometry.write(geometry);
        self.next = None;
    }

    /// # Safety
    /// This slot holds the initialized payload described by `geometry`.
    pub(crate) unsafe fn retain(&mut self, geometry: Geometry) {
        self.initialize(geometry);
        self.remaining = transfer::Len::from_nonzero(geometry.wire());
    }

    /// # Safety
    /// This reservation has been initialized with its payload geometry.
    pub(crate) unsafe fn geometry(&self) -> Geometry {
        unsafe { self.geometry.assume_init() }
    }

    /// # Safety
    /// The slot owns the initialized, entirely unsent payload and its geometry.
    pub(crate) unsafe fn publish(&mut self) {
        self.remaining = transfer::Len::from_nonzero(unsafe { self.geometry() }.wire());
    }

    pub(crate) fn insert(&mut self, value: T, tag: K, geometry: Geometry) {
        self.value.write((value, MaybeUninit::new(tag)));
        // SAFETY: the admitted payload and its tag now occupy this slot.
        unsafe { self.retain(geometry) };
    }
}

impl<T, K: Copy, P: position::State> Drop for Cell<'_, T, K, P> {
    fn drop(&mut self) {
        if !self.remaining.is_zero() {
            // SAFETY: this cell owns the initialized payload identified by its positive suffix.
            unsafe { self.value.assume_init_drop() };
        }
    }
}

pub(crate) struct Node<'d, T, K: Copy, P: position::State> {
    pub(crate) cell: region::Value<region::Identity<'d>, Cell<'d, T, K, P>>,
}

impl<'d, T, K: Copy, P: position::State> Node<'d, T, K, P> {
    const fn vacant(token: &region::Token<region::Identity<'d>>, next: Option<Index<'d>>) -> Self {
        Self {
            cell: token.bind(Cell::vacant(next)),
        }
    }

    pub(crate) fn chunks<'a>(
        &'a self,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> T::Cursor<'a>
    where
        T: data::raw::Payload<'d, Position = P>,
    {
        let cell = token.borrow_mut(&self.cell);
        let source = &unsafe { cell.value.assume_init_ref() }.0;
        let geometry = unsafe { cell.geometry() };
        let position = unsafe { cell.position.assume_init_mut() };
        let total = transfer::Len::from_nonzero(geometry.wire());
        let offset = data::Offset::from_len(total.abs_diff(cell.remaining));
        // SAFETY: this published cell retains the same owner, positive suffix
        // and checkpoint until its exclusive token loan ends.
        unsafe { source.resume(position, offset) }
    }

    pub(crate) fn release<M, D>(
        &self,
        queue: metadata::Queue<'_, 'd, T, K, M, D, P>,
        index: Index<'d>,
        account: credit::Account<'_, 'd>,
        token: &mut region::Token<region::Identity<'d>>,
    ) where
        M: credit::Access<'d>,
        D: demand::Mode,
    {
        let cell = token.borrow_mut(&self.cell);
        let resident = unsafe { cell.geometry() }.resident();
        queue.pool.store.recycle_cell(cell, index);
        M::refund(
            token,
            credit::Lane::new(queue),
            account,
            credit::Amount::new(Entries::new(1), resident),
        );
    }

    pub(crate) unsafe fn retire<'body, 'queue: 'body, M: credit::Access<'d>, D: demand::Mode>(
        &'body self,
        queue: metadata::Queue<'queue, 'd, T, K, M, D, P>,
        account: credit::Account<'_, 'd>,
        index: Index<'d>,
        token: &'body mut region::Token<region::Identity<'d>>,
    ) -> (
        Option<Index<'d>>,
        slot::Occupied<'body, (T, MaybeUninit<K>)>,
    ) {
        let cell = token.borrow_mut(&self.cell);
        let next = cell.next;
        cell.remaining = transfer::Len::ZERO;
        unsafe { depot::raw::EndsPop::advance(&account.state().links, next) };
        self.release(queue, index, account, token);
        let cell = token.borrow_mut(&self.cell);
        let body = unsafe { slot::raw::Init::assume_init(slot::Vacant::new(&mut cell.value)) };
        (next, body)
    }
}

pub(crate) struct Slab<'d, T, K: Copy, P: position::State> {
    nodes: Box<[Node<'d, T, K, P>]>,
    pub(in crate::network::conn::egress::metadata) free: cell::Cell<Option<Index<'d>>>,
}

impl<'d, T, K: Copy, P: position::State> Slab<'d, T, K, P> {
    pub(crate) fn node(&self, index: Index<'d>) -> &Node<'d, T, K, P> {
        unsafe { self.nodes.get_unchecked(index.offset()) }
    }

    pub(crate) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        len: Entries,
    ) -> Result<Self, alloc::Error> {
        let raw = len.raw();
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(raw as usize, ())?);
        let nodes = loop {
            fill = match fill.next() {
                ops::ControlFlow::Continue(vacant) => {
                    let index = vacant.index();
                    let next = index as u32 + 1;
                    let link = if next < raw {
                        Some(Index::new(num::NonZero::<u32>::MIN.saturating_add(next)))
                    } else {
                        None
                    };
                    vacant.insert(Node::vacant(token, link))
                }
                ops::ControlFlow::Break(block) => break block.into_boxed(),
            };
        };
        Ok(Self {
            nodes,
            free: cell::Cell::new((raw != 0).then_some(Index::new(num::NonZero::<u32>::MIN))),
        })
    }

    pub(crate) fn take_one(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Taken<'_, 'd, T, K, P>> {
        Some(self.take_through(token, self.free.get()?))
    }

    pub(crate) fn take_pair(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(Index<'d>, Index<'d>), Entries> {
        let first = self.free.get().ok_or(Entries::new(0))?;
        let second = self.next(token, first).ok_or(Entries::new(1))?;
        self.take_through(token, second);
        Ok((first, second))
    }

    pub(in crate::network::conn::egress::metadata) fn take_through(
        &self,
        token: &region::Token<region::Identity<'d>>,
        last: Index<'d>,
    ) -> Taken<'_, 'd, T, K, P> {
        let node = self.node(last);
        self.free.set(token.borrow(&node.cell).next);
        Taken { index: last, node }
    }

    pub(crate) fn next(
        &self,
        token: &region::Token<region::Identity<'d>>,
        index: Index<'d>,
    ) -> Option<Index<'d>> {
        token.borrow(&self.node(index).cell).next
    }

    fn set_next(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        next: Option<Index<'d>>,
    ) {
        token.borrow_mut(&self.node(index).cell).next = next;
    }

    pub(in crate::network::conn::egress::metadata) fn append(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        links: &ends::Cell<Option<Index<'d>>>,
        first: Index<'d>,
        last: Option<Index<'d>>,
    ) {
        let previous = links.back();
        if let Some(previous) = previous {
            self.set_next(token, previous, Some(first));
        }
        // SAFETY: first through last is a detached nonempty chain from this slab.
        unsafe { ends::Cell::append(depot::raw::Proof::new((links, Some(first), last, previous))) };
    }

    pub(crate) fn recycle(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
    ) {
        self.recycle_cell(token.borrow_mut(&self.node(index).cell), index);
    }

    pub(in crate::network::conn::egress::metadata) fn recycle_cell(
        &self,
        cell: &mut Cell<'d, T, K, P>,
        index: Index<'d>,
    ) {
        cell.next = self.free.get();
        self.free.set(Some(index));
    }
}

const _: () = assert!(usize::BITS >= u32::BITS);
