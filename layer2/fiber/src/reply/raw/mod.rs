mod arena;
mod failure;
mod lane;
mod push;
mod receiver;
mod storage;
mod terminal;
mod vacant;

pub use arena::Arena;
pub use failure::Failure;
pub use lane::Lane;
pub use push::Push;
pub use receiver::Receiver;
pub use storage::Storage;
pub(in crate::reply) use terminal::Terminal;
pub use vacant::Vacant;

use crate::reply::{
    self, Work, layout, order,
    retain::{self, grant::amounts, pool},
    usage::{self, amount},
};
use dope::{
    core::driver::{route::Identity, schedule::ready::wake::Waker},
    manifold::client::conn,
};
use o3::{
    alloc,
    base::num::bounded,
    depot::{
        self,
        arena::{linked, slab::key},
        queue::links,
    },
    mem::rc,
};
use std::{
    cell::Cell,
    marker,
    mem::{MaybeUninit, align_of, size_of},
    num::NonZero,
    ops::ControlFlow,
    ptr, task,
};

/// A lane with capacity for N commands and one terminal reply.
pub struct Group<L, const N: usize>(L);

pub struct Failed<C> {
    pub(in crate::reply) value: C,
    pub(in crate::reply) amount: amounts::Failure,
}

pub(crate) struct State<E, const KINDS: usize = 1> {
    pub(in crate::reply) end: End<E>,
    pub(in crate::reply) owner: pool::Owner<KINDS>,
}

pub struct Slot<'a, 's, 'd, D, A: amount::Amount, E = D, const KINDS: usize = 1> {
    pub(in crate::reply) state: &'a mut State<E, KINDS>,
    pub(in crate::reply) signal: &'a mut Signal<'d>,
    pub(in crate::reply) backing: &'s Backing<'d, D, A>,
    pub(in crate::reply) index: Index,
}

impl<'d, D, A: amount::Amount, E, const KINDS: usize> Slot<'_, '_, 'd, D, A, E, KINDS> {
    pub(super) fn end<const DRAINING: bool, F: From<E>>(
        &mut self,
        wake: Option<Waker<'d>>,
    ) -> task::Poll<Result<(), F>> {
        let end = ptr::from_mut(&mut self.state.end);
        let failure = match unsafe { &mut *end } {
            End::Complete => return task::Poll::Ready(Ok(())),
            End::Failed(failure) => unsafe {
                End::take_failed::<false>(end, ptr::from_mut(failure))
            },
            End::DrainingFailed(failure) if DRAINING => unsafe {
                End::take_failed::<true>(end, ptr::from_mut(failure))
            },
            _ => {
                if let Some(wake) = wake {
                    self.signal.register(wake);
                }
                return task::Poll::Pending;
            }
        };
        task::Poll::Ready(Err(F::from(self.release(failure))))
    }

    pub(in crate::reply) fn release(&mut self, Failed { value, amount }: Failed<E>) -> E {
        let key = unsafe { self.backing.resources.key(self.index) };
        unsafe { self.state.owner.sum.refund::<true, _>(key, amount) };
        value
    }
}

impl<'s, 'd, D, A: usage::ValueAmount, E, const KINDS: usize> Slot<'_, 's, 'd, D, A, E, KINDS> {
    fn try_first(&mut self) -> Result<Option<retain::raw::Node<'s, 'd, D, A>>, rc::Error> {
        let output = Cell::new(MaybeUninit::uninit());
        // SAFETY: continuation proves try_node initialized this exact output.
        Ok(self
            .try_node(&output)?
            .continue_value()
            .map(|()| unsafe { output.into_inner().assume_init() }))
    }

    fn try_node<V: From<retain::raw::Node<'s, 'd, D, A>>>(
        &mut self,
        output: &Cell<MaybeUninit<V>>,
    ) -> Result<ControlFlow<()>, rc::Error> {
        let owner = &mut self.state.owner;
        let Some((index, front)) = (unsafe { self.backing.items.fifo_front(&owner.data) }) else {
            return Ok(ControlFlow::Break(()));
        };
        let key = unsafe { self.backing.resources.key(self.index) };
        let claim = unsafe { owner.sum.try_node(key, front.1) }?;
        let value = depot::raw::Arena::fifo_detach(unsafe {
            depot::raw::Proof::new(((&self.backing.items, &mut owner.data), index))
        });
        output.set(MaybeUninit::new(V::from(retain::raw::Node {
            value,
            _claim: claim,
            _region: marker::PhantomData,
        })));
        Ok(ControlFlow::Continue(()))
    }
}

impl<E, const KINDS: usize> State<E, KINDS> {
    pub(in crate::reply) fn drain<'d, D, A: amount::Amount>(
        &mut self,
        backing: &Backing<'d, D, A>,
        key: pool::Key<'_, 'd>,
    ) -> Work {
        if let Some(head) = self.owner.data.head() {
            // SAFETY: the retiring slot owns this live FIFO and this exact resource key.
            unsafe { backing.retire_head(&mut self.owner, key, head) };
            return if !self.owner.data.is_empty()
                || matches!(self.end, End::Failed(_) | End::DrainingFailed(_))
            {
                Work::Pending
            } else {
                Work::Idle
            };
        }
        if let Some(Failed { value, amount }) = self.end.take_failure() {
            drop(value);
            unsafe { self.owner.sum.refund::<false, _>(key, amount) };
        }
        Work::Idle
    }
}

const _: [(); size_of::<reply::Item<(), usage::Usage>>()] = [(); size_of::<usage::Usage>()];
const _: [(); size_of::<Failed<u64>>()] = [(); size_of::<(u64, usage::Usage)>()];

pub enum End<E> {
    Open,
    Complete,
    Failed(Failed<E>),
    Draining,
    DrainingFailed(Failed<E>),
    Drained,
}

impl<E> End<E> {
    pub(in crate::reply) unsafe fn take_failed<const DRAINING: bool>(
        end: *mut Self,
        failure: *mut Failed<E>,
    ) -> Failed<E> {
        let value = unsafe { ptr::read(failure) };
        unsafe {
            ptr::write(
                end,
                if DRAINING {
                    Self::Draining
                } else {
                    Self::Complete
                },
            );
        }
        value
    }
    pub(in crate::reply) fn take_failure(&mut self) -> Option<Failed<E>> {
        let end = ptr::from_mut(self);
        match unsafe { &mut *end } {
            Self::Failed(failure) => {
                Some(unsafe { Self::take_failed::<false>(end, ptr::from_mut(failure)) })
            }
            Self::DrainingFailed(failure) => {
                Some(unsafe { Self::take_failed::<true>(end, ptr::from_mut(failure)) })
            }
            _ => None,
        }
    }
}

impl<E> End<E> {
    /// # Safety
    /// This is the selected Open end; value owns this same admitted amount.
    pub unsafe fn fail(&mut self, value: E, amount: amounts::Failure) {
        *self = Self::Failed(Failed { value, amount });
    }

    /// # Safety
    /// This is the selected Open end; conversion creates a zero-resource failure.
    pub unsafe fn fail_zero<'cause, C>(&mut self, cause: &'cause C)
    where
        E: From<&'cause C>,
    {
        unsafe { self.fail(E::from(cause), amounts::Failure::empty()) };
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
    pub(in crate::reply) const fn new() -> Self {
        Self { wake: None }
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

impl Retirement {
    const fn next(self) -> Self {
        match self {
            Self::Released => Self::Entry,
            Self::Entry => Self::Released,
        }
    }
}
pub(in crate::reply) struct Backing<'region, D, A: amount::Amount> {
    pub(in crate::reply) items: depot::raw::Arena<reply::Item<D, A>, (), false>,
    pub(in crate::reply) resources: pool::Storage<'region>,
}

impl<'region, D, A: amount::Amount> Backing<'region, D, A> {
    /// # Safety
    /// The head belongs to this owner's FIFO in this backing and is charged to its key.
    pub(in crate::reply) unsafe fn retire_head<const KINDS: usize>(
        &self,
        owner: &mut pool::Owner<KINDS>,
        key: pool::Key<'_, 'region>,
        head: linked::raw::Index,
    ) {
        let node = depot::raw::Arena::fifo_detach(unsafe {
            depot::raw::Proof::new(((&self.items, &mut owner.data), head))
        });
        let amount = node.get().1;
        drop(node);
        unsafe { owner.sum.refund::<false, _>(key, amount) };
    }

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
