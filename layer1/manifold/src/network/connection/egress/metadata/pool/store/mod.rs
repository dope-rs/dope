use std::{mem::MaybeUninit, num};

use o3::{alloc, base::cell::region, depot, depot::arena::linked::head, mem::slot};

use crate::network::connection::egress::metadata::pool::store::index::Index;
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::egress::{credit, metadata};
use dope_net::link::egress::data;

pub(crate) mod index;

#[repr(C)]
pub(crate) struct Cell<'d, T, K: Copy, P: data::position::State> {
    pub(crate) value: MaybeUninit<(T, MaybeUninit<K>)>,
    pub(crate) entry: MaybeUninit<credit::Stored>,
    pub(crate) position: MaybeUninit<P>,
    pub(crate) next: Option<Index<'d>>,
    pub(crate) occupied: bool,
}

impl<T, K: Copy, P: data::position::State> Unpin for Cell<'_, T, K, P> {}

impl<'d, T, K: Copy, P: data::position::State> Cell<'d, T, K, P> {
    pub(crate) unsafe fn initialize(
        &mut self,
        geometry: dope_net::link::egress::Geometry,
        lane: dope_net::link::egress::lane::Lane,
    ) {
        self.position.write(P::default());
        self.entry.write(credit::Stored {
            total: geometry.wire(),
            bytes: geometry.wire(),
            resident: geometry.resident(),
            lane,
        });
        self.next = None;
    }
}

pub(crate) struct Node<'d, T, K: Copy, P: data::position::State> {
    pub(crate) cell: region::Value<region::Identity<'d>, Cell<'d, T, K, P>>,
}

impl<'d, T, K: Copy, P: data::position::State> Node<'d, T, K, P> {
    const fn vacant(token: &region::Token<region::Identity<'d>>, next: Option<Index<'d>>) -> Self {
        Self {
            cell: token.bind(Cell {
                value: MaybeUninit::uninit(),
                entry: MaybeUninit::uninit(),
                position: MaybeUninit::uninit(),
                next,
                occupied: false,
            }),
        }
    }

    pub(crate) fn release_detached<M, D>(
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
        let resident = unsafe { cell.entry.assume_init_ref() }.resident;
        queue.pool.store.recycle_cell(cell, index);
        unsafe {
            account.release(credit::Amount::new(
                dope_net::link::egress::Entries::new(1),
                resident,
            ))
        };
        credit::Lane::new(queue).released(token);
    }

    pub(crate) unsafe fn retire<'body, 'queue: 'body, D: demand::Mode>(
        &'body self,
        queue: metadata::Queue<'queue, 'd, T, K, credit::Ready<'d>, D, P>,
        account: credit::Account<'_, 'd>,
        index: Index<'d>,
        token: &'body mut region::Token<region::Identity<'d>>,
    ) -> (
        Option<Index<'d>>,
        slot::Occupied<'body, (T, MaybeUninit<K>)>,
    ) {
        let cell = token.borrow_mut(&self.cell);
        let next = cell.next;
        cell.occupied = false;
        unsafe { o3::depot::raw::EndsPop::advance(&account.state().links, next) };
        self.release_detached(queue, index, account, token);
        let cell = token.borrow_mut(&self.cell);
        let body = unsafe { slot::raw::Vacant::new(&mut cell.value).assume_init() };
        (next, body)
    }
}

pub(crate) struct Slab<'d, T, K: Copy, P: data::position::State> {
    pub(crate) nodes: Box<[Node<'d, T, K, P>]>,
    pub(crate) free: head::Cell<Option<Index<'d>>>,
}

struct Free<'a, 'd, T, K: Copy, P: data::position::State> {
    cell: &'a mut Cell<'d, T, K, P>,
    index: Index<'d>,
}

unsafe impl<'a, 'd, T, K: Copy, P: data::position::State>
    depot::raw::HeadPop<Option<Index<'d>>, &'a mut region::Token<region::Identity<'d>>>
    for &Slab<'d, T, K, P>
{
    type Output = Index<'d>;

    unsafe fn pop(
        self,
        index: Index<'d>,
        token: &'a mut region::Token<region::Identity<'d>>,
    ) -> (Option<Index<'d>>, Self::Output) {
        (self.next(token, index), index)
    }
}

unsafe impl<'a, 'd, T, K: Copy, P: data::position::State>
    depot::raw::HeadPop<Option<Index<'d>>, (&'a mut region::Token<region::Identity<'d>>, Index<'d>)>
    for &Slab<'d, T, K, P>
{
    type Output = (Index<'d>, Index<'d>);

    unsafe fn pop(
        self,
        first: Index<'d>,
        (token, second): (&'a mut region::Token<region::Identity<'d>>, Index<'d>),
    ) -> (Option<Index<'d>>, Self::Output) {
        (self.next(token, second), (first, second))
    }
}

unsafe impl<'d, T, K: Copy, P: data::position::State> depot::raw::HeadPush<Option<Index<'d>>>
    for Free<'_, 'd, T, K, P>
{
    unsafe fn push(self, (): (), head: Option<Index<'d>>) -> Index<'d> {
        self.cell.next = head;
        self.index
    }
}

impl<'d, T, K: Copy, P: data::position::State> Slab<'d, T, K, P> {
    pub(crate) fn node(&self, index: Index<'d>) -> &Node<'d, T, K, P> {
        unsafe { self.nodes.get_unchecked(index.offset()) }
    }

    pub(crate) fn try_new(
        token: &region::Token<region::Identity<'d>>,
        len: dope_net::link::egress::Entries,
    ) -> Result<Self, alloc::Error> {
        let raw = len.raw();
        Ok(Self {
            nodes: alloc::BoxSliceExt::try_from_fn(raw as usize, |index| {
                let next = index as u32 + 1;
                let link = if next < raw {
                    let key = unsafe { num::NonZero::<u32>::new_unchecked(next + 1) };
                    Some(Index::new(key))
                } else {
                    None
                };
                Node::vacant(token, link)
            })?,
            free: head::Cell::new((raw != 0).then_some(Index::new(num::NonZero::<u32>::MIN))),
        })
    }

    pub(crate) fn take_one(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<Index<'d>> {
        let front = self.free.front()?;
        Some(unsafe { depot::raw::HeadPop::apply(self, front, token) })
    }

    pub(crate) fn take_pair(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Result<(Index<'d>, Index<'d>), dope_net::link::egress::Entries> {
        let front = self
            .free
            .front()
            .ok_or(dope_net::link::egress::Entries::new(0))?;
        let first = front.item();
        let second = self
            .next(token, first)
            .ok_or(dope_net::link::egress::Entries::new(1))?;
        Ok(unsafe { depot::raw::HeadPop::apply(self, front, (token, second)) })
    }

    pub(crate) fn chunks<'a>(
        &'a self,
        token: &'a mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
    ) -> T::Cursor<'a>
    where
        T: data::raw::Payload<'d, Position = P>,
    {
        let cell = token.borrow_mut(&self.node(index).cell);
        let source = &unsafe { cell.value.assume_init_ref() }.0;
        let stored = unsafe { cell.entry.assume_init_ref() };
        let position = unsafe { cell.position.assume_init_mut() };
        let total = dope_core::io::transfer::Len::from_nonzero(stored.total);
        let remaining = dope_core::io::transfer::Len::from_nonzero(stored.bytes);
        let offset = data::Offset::from_len(total.abs_diff(remaining));
        // SAFETY: this published cell retains the same owner, positive suffix
        // and checkpoint until its exclusive token loan ends.
        unsafe { source.resume(position, offset) }
    }

    pub(crate) fn next(
        &self,
        token: &region::Token<region::Identity<'d>>,
        index: Index<'d>,
    ) -> Option<Index<'d>> {
        token.borrow(&self.node(index).cell).next
    }

    pub(crate) fn set_next(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
        next: Option<Index<'d>>,
    ) {
        token.borrow_mut(&self.node(index).cell).next = next;
    }

    pub(crate) fn recycle(
        &self,
        token: &mut region::Token<region::Identity<'d>>,
        index: Index<'d>,
    ) {
        self.recycle_cell(token.borrow_mut(&self.node(index).cell), index);
    }

    pub(crate) fn recycle_cell(&self, cell: &mut Cell<'d, T, K, P>, index: Index<'d>) {
        unsafe { depot::raw::HeadPush::apply(Free { cell, index }, &self.free, ()) }
    }
}

const _: () = assert!(usize::BITS >= u32::BITS);
