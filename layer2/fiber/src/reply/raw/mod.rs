mod arena;
mod failure;
mod lane;
mod push;
mod receiver;
mod storage;
mod terminal;
mod vacant;

pub use arena::Arena;
use arena::State;
pub use failure::Failure;
pub use lane::Lane;
pub use push::Push;
pub use receiver::Receiver;
pub use storage::Storage;
pub(in crate::reply) use terminal::Terminal;
pub use vacant::Vacant;

use crate::reply::{
    self, Item, layout, order,
    retain::{
        self,
        grant::amounts,
        pool::{self, owner},
    },
    usage::{self, amount},
};
use dope::{
    core::driver::{route::Identity, schedule::ready::wake::Waker},
    manifold::client::conn,
};
use o3::{
    alloc,
    base::{cell::region, num::bounded},
    depot::{self, arena::slab::key, queue::links},
    mem::{rc, slot},
};
use std::{
    marker,
    mem::{align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    ptr,
    task::{self, ready},
};

/// A lane with capacity for N commands and one terminal reply.
pub struct Group<L, const N: usize>(pub(in crate::reply) L);

pub struct Cursor<'a, R, const N: usize> {
    lane: (R, LaneIndex),
    slots: &'a (Index, [Index; N]),
    position: usize,
}

pub struct Current<'p, 'a, R, const N: usize> {
    cursor: &'p mut Cursor<'a, R, N>,
    index: &'a Index,
}

impl<'a, R: Copy, const N: usize> Cursor<'a, R, N> {
    pub fn new(group: slot::Occupied<'a, Receiver<R, N>>) -> Self {
        let group = group.detach();
        Self {
            lane: (group.arena, group.lane),
            slots: &group.slots,
            position: 0,
        }
    }

    pub fn current(&mut self) -> Option<(usize, Current<'_, 'a, R, N>)> {
        let (terminal, commands) = self.slots;
        let index = match commands.get(self.position) {
            Some(index) => index,
            None if self.position == N => terminal,
            None => return None,
        };
        Some((
            self.position,
            Current {
                cursor: self,
                index,
            },
        ))
    }
}

impl<'s, 'd, D, A: amount::Amount, E, K, const ONE: bool, const KINDS: usize, const N: usize>
    Cursor<'_, &'s Arena<'d, D, A, E, K, ONE, KINDS>, N>
{
    pub fn retire(&mut self) {
        let (terminal, commands) = self.slots;
        if let Some(commands) = commands.get(self.position..) {
            let (arena, index) = self.lane;
            receiver::retire_tail(Lane { arena, index }, commands, *terminal);
            self.position = N + 1;
        }
    }
}

impl<R: Copy, const N: usize> Current<'_, '_, R, N> {
    pub fn take(self) -> Receiver<R> {
        self.cursor.position += 1;
        self.receiver()
    }

    fn receiver(&self) -> Receiver<R> {
        let (arena, lane) = self.cursor.lane;
        Receiver {
            arena,
            lane,
            slots: (*self.index, []),
        }
    }
}

type HeldNode<'s, 'd, D, A> = retain::raw::Node<'s, 'd, D, A, retain::Held<'s, 'd>>;
type Read<'s, 'd, D, A, E> = Result<Option<HeldNode<'s, 'd, D, A>>, E>;
type Taken<'p, 's, 'd, D, A, E> =
    task::Poll<ControlFlow<(), slot::Occupied<'p, Read<'s, 'd, D, A, E>>>>;

/// A completed receiver's first item, borrowed in its original slot.
pub struct Front<'a, 's, 'd, D, A: amount::Amount, const ONE: bool> {
    item: depot::raw::Front<'a, 's, Item<D, A>, false>,
    sum: &'a mut owner::raw::Sum,
    storage: &'s pool::Storage<'d>,
    index: Index,
}

impl<'a, 's: 'a, 'd, D, A: amount::Amount, const ONE: bool> Front<'a, 's, 'd, D, A, ONE> {
    fn new<const KINDS: usize>(
        owner: &'a mut owner::Owner<KINDS>,
        backing: &'s Backing<'d, D, A>,
        index: Index,
    ) -> Option<Self> {
        let item = unsafe { backing.items.fifo_front(&mut owner.data) }?;
        Some(Self {
            item,
            sum: &mut owner.sum,
            storage: &backing.resources,
            index,
        })
    }

    pub fn retain(self) -> Result<HeldNode<'s, 'd, D, A>, rc::Error> {
        let amount = self.item.get().1;
        let key = unsafe { self.storage.key(self.index) };
        // SAFETY: ONE admits at most one item, taken only after completion.
        let held = unsafe { key.try_hold::<ONE, _>(amount.retained()) }?;
        let value = self.item.detach();
        unsafe { self.sum.detach::<false, _>(key, amount) };
        Ok(HeldNode {
            value,
            _claim: held,
            _region: marker::PhantomData,
        })
    }
}

impl<'s, 'd, D, A: amount::Amount> Front<'_, 's, 'd, D, A, true> {
    /// Reclaim an acknowledgement or take the sole stored reply after completion.
    pub fn poll_take<'p, E, K, F: From<E> + From<rc::Error>, const KINDS: usize, const N: usize>(
        current: Current<'_, '_, &'s Arena<'d, D, A, E, K, true, KINDS>, N>,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Waker<'d>,
        place: slot::raw::Vacant<'p, Read<'s, 'd, D, A, F>>,
    ) -> Taken<'p, 's, 'd, D, A, F> {
        let receiver = current.receiver();
        let mut slot = Arena::slot(token, &receiver);
        let outcome = ready!(slot.end(Some(wake)));
        current.cursor.position += 1;
        if matches!(outcome, Ok(ControlFlow::Break(()))) {
            // SAFETY: the unlinked acknowledgement owns this unchanged lane charge.
            let _release = unsafe { receiver.arena.discard::<true>(receiver.lane, slot.entry) };
            return task::Poll::Ready(ControlFlow::Break(()));
        }
        let value = outcome.map_err(F::from).and_then(|_end| {
            slot.front::<true>()
                .map(Front::retain)
                .transpose()
                .map_err(F::from)
        });
        receiver.retire();
        task::Poll::Ready(ControlFlow::Continue(place.insert(value)))
    }

    pub fn poll_node<E, K, F: From<E> + From<rc::Error>, const KINDS: usize>(
        receiver: &Receiver<&'s Arena<'d, D, A, E, K, true, KINDS>>,
        token: &mut region::Token<region::Identity<'d>>,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Read<'s, 'd, D, A, F>> {
        let mut slot = Arena::slot(token, receiver);
        let _ = ready!(slot.end(wake))?;
        task::Poll::Ready(
            slot.front::<true>()
                .map(Front::retain)
                .transpose()
                .map_err(F::from),
        )
    }
}

pub struct Failed<C> {
    pub(in crate::reply) value: C,
    pub(in crate::reply) amount: amounts::Failure,
}

impl<E> Failed<E> {
    #[cold]
    fn refund<const N: usize>(
        self,
        owner: &mut owner::Owner<N>,
        storage: &pool::Storage<'_>,
        index: Index,
    ) -> E {
        // SAFETY: the taken failure owns this entry's unchanged charge.
        unsafe {
            owner
                .sum
                .refund::<false, _>(storage.key(index), self.amount)
        };
        self.value
    }
}

const _: [(); size_of::<reply::Item<(), usage::Usage>>()] = [(); size_of::<usage::Usage>()];
const _: [(); size_of::<Failed<u64>>()] = [(); size_of::<(u64, usage::Usage)>()];

pub enum End<E> {
    Open,
    Complete,
    Acknowledged,
    Failed(Failed<E>),
    Drained,
}

impl<E> End<E> {
    /// # Safety
    /// The failure is the active payload of this exclusively loaned end.
    unsafe fn take_failed(end: *mut Self, failure: &mut Failed<E>) -> Failed<E> {
        let value = unsafe { ptr::read(failure) };
        unsafe { ptr::write(end, Self::Complete) };
        value
    }
}

const _: [(); size_of::<End<()>>()] = [(); 3 * size_of::<usize>()];
const _: [(); size_of::<End<u64>>()] = [(); 4 * size_of::<usize>()];

pub struct Entry<'d, E, K, const KINDS: usize = 1> {
    pub(in crate::reply) state: State<E, KINDS>,
    pub(in crate::reply) member: order::raw::Member<K>,
    pub(in crate::reply) signal: Signal<'d>,
}

pub struct Signal<'region> {
    wake: Option<Waker<'region>>,
}

impl<'region> Signal<'region> {
    pub(in crate::reply) const fn new(wake: Option<Waker<'region>>) -> Self {
        Self { wake }
    }

    pub fn notify(&mut self) {
        if let Some(wake) = self.wake.take() {
            wake.wake();
        }
    }

    pub(in crate::reply) fn register(&mut self, wake: Waker<'region>) {
        self.wake = Some(wake);
    }
}

pub enum EntryTag {}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct EntryKey(key::Handle<EntryTag>);

impl EntryKey {
    /// # Safety
    /// The handle must come from this reply layout's bounded entry store.
    pub(in crate::reply) const unsafe fn from_raw(raw: key::Handle<EntryTag>) -> Self {
        Self(raw)
    }

    pub(in crate::reply) const fn raw(self) -> key::Handle<EntryTag> {
        self.0
    }

    pub(in crate::reply) fn index(self) -> Index {
        // SAFETY: EntryKey construction retains this bounded entry-store index.
        unsafe { depot::raw::Compact::from_raw(self.0.index()) }
    }
}

#[derive(Clone, Copy, Eq, PartialEq)]
#[repr(transparent)]
pub struct Index(bounded::raw::U32<0, { layout::MAXIMUM_ENTRIES.get() as u32 - 1 }>);

impl Index {
    pub(in crate::reply) const fn get(self) -> usize {
        self.0.into_usize()
    }
}

impl From<Index> for links::Index {
    fn from(index: Index) -> Self {
        Self::from(index.0)
    }
}

// SAFETY: both conversions preserve the same bounded entry value unchanged.
unsafe impl depot::raw::Compact for Index {
    const MAX: u32 = layout::MAXIMUM_ENTRIES.get() as u32 - 1;

    fn into_raw(self) -> u32 {
        self.0.get()
    }

    unsafe fn from_raw(raw: u32) -> Self {
        // SAFETY: Compact requires raw within this exact inclusive bound.
        Self(unsafe { bounded::raw::U32::from_proven(raw) })
    }
}

const _: [(); size_of::<EntryKey>()] = [(); size_of::<u64>()];
const _: [(); size_of::<Index>()] = [(); size_of::<u32>()];

// SAFETY: both conversions preserve the same bounded lane value unchanged.
unsafe impl depot::raw::Compact for LaneIndex {
    const MAX: u32 = u32::MAX - 2;

    fn into_raw(self) -> u32 {
        self.get() as u32
    }

    unsafe fn from_raw(raw: u32) -> Self {
        // SAFETY: Compact requires raw within this exact inclusive bound.
        Self::from(unsafe { bounded::raw::U32::from_proven(raw) })
    }
}

/// Identity of one lane within a reply arena layout.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(transparent)]
pub struct LaneIndex(bounded::raw::U32<0, { u32::MAX - 2 }>);

impl LaneIndex {
    /// Creates a lane identity for a later arena-capacity check.
    pub const fn new<const INDEX: u32>() -> Self {
        Self(bounded::raw::U32::exact::<INDEX>())
    }

    pub const ZERO: Self = Self(bounded::raw::U32::exact::<0>());

    pub fn from_conn<ID: Identity>(lane: conn::Lane<'_, ID>) -> Self {
        let index = lane.slot().position().get() - 1;
        // SAFETY: connection slot indices are bounded by the 24-bit route domain.
        unsafe { depot::raw::Compact::from_raw(index) }
    }

    pub(in crate::reply) const fn try_within(
        index: Self,
        lanes: NonZero<u32>,
    ) -> Result<Self, Error> {
        if index.get() >= lanes.get() as usize {
            return Err(Error::Lane {
                index,
                capacity: lanes,
            });
        }
        Ok(index)
    }

    pub const fn get(self) -> usize {
        self.0.into_usize()
    }
}

impl From<LaneIndex> for links::Index {
    fn from(index: LaneIndex) -> Self {
        Self::from(index.0)
    }
}

impl From<bounded::raw::U32<0, { u32::MAX - 2 }>> for LaneIndex {
    fn from(index: bounded::raw::U32<0, { u32::MAX - 2 }>) -> Self {
        Self(index)
    }
}

const _: [(); size_of::<LaneIndex>()] = [(); size_of::<u32>()];

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Error {
    Lane {
        index: LaneIndex,
        capacity: NonZero<u32>,
    },
}

const _: [(); size_of::<Error>()] = [(); 2 * size_of::<u32>()];
#[must_use = "released lane evidence must be consumed"]
#[repr(transparent)]
pub struct Released(NonZero<usize>);

impl Released {
    pub(in crate::reply) const fn new(index: LaneIndex) -> Self {
        Self(NonZero::<usize>::MIN.saturating_add(index.get()))
    }

    pub fn index(self) -> LaneIndex {
        unsafe { depot::raw::Compact::from_raw((self.0.get() - 1) as u32) }
    }
}

const _: [(); size_of::<Released>()] = [(); size_of::<usize>()];
const _: [(); align_of::<Released>()] = [(); align_of::<usize>()];
const _: [(); size_of::<Option<Released>>()] = [(); size_of::<usize>()];

/// Sole authority to advance retirement of this occupied reply entry.
#[repr(transparent)]
pub struct Retired(Index);

impl Retired {
    pub(in crate::reply) const fn new(index: Index) -> Self {
        Self(index)
    }

    pub(in crate::reply) const fn index(&self) -> Index {
        self.0
    }
}
#[derive(Clone, Copy)]
enum Retirement {
    Released,
    Entry,
}

pub(in crate::reply) struct Backing<'region, D, A: amount::Amount> {
    pub(in crate::reply) items: depot::raw::Arena<reply::Item<D, A>, (), false>,
    pub(in crate::reply) resources: pool::Storage<'region>,
}

impl<'region, D, A: amount::Amount> Backing<'region, D, A> {
    pub(in crate::reply) fn try_new<const ONE: bool>(
        layout: layout::Layout<ONE>,
    ) -> Result<Self, alloc::Error> {
        let lanes = pool::Lanes::try_new(layout)?;
        let items = depot::raw::Arena::try_new(layout.data_limit::<A>())?;
        let resource = pool::Storage::try_new(layout, lanes)?;
        Ok(Self {
            items,
            resources: resource,
        })
    }
}

pub(in crate::reply) struct Cause<'a, C>(pub(in crate::reply) &'a C);
impl<E> From<()> for End<E> {
    fn from((): ()) -> Self {
        End::Complete
    }
}
impl<'a, E: From<&'a C>, C> From<Cause<'a, C>> for End<E> {
    fn from(cause: Cause<'a, C>) -> Self {
        Self::Failed(Failed {
            value: cause.0.into(),
            amount: amounts::Failure::empty(),
        })
    }
}
