use std::{
    cell::{Cell, UnsafeCell},
    marker::PhantomData,
    mem::MaybeUninit,
    ops::ControlFlow,
    ptr::NonNull,
};

use crate::network::{
    conn::{
        egress::{self, credit, exec, reserve::demand},
        pool::{Key, Physical},
        setup::Native,
        slot::transmit::direct,
    },
    listener::{
        self,
        conn::write,
        writer::{
            flow,
            memory::{self, Flight, Header, geometry::Geometry},
            state,
        },
    },
    wire,
};
use dope_core::driver::{
    self,
    route::{Identity, table},
    schedule::ready,
};
use dope_net::link::egress::{Charge, ResidentSize, WireBytes, data};
use o3::{
    alloc::{self, array},
    base::{Either, cell::region},
    buffer::hold,
    depot::{
        self,
        arena::pool::{self, recycle},
        capacity,
        queue::links,
    },
    mem,
};

enum Supply<F, G> {
    Full(F),
    Pooled(G),
    Absent,
}

type Selection<'a, 'd, ID, T, N, const GRANTS: usize> = Result<
    [Option<listener::raw::Full<'a, UnsafeCell<T>, N>>; GRANTS],
    (Deferred, Physical<'d, ID>, ready::Target<'d>),
>;
type DirectSupply<'d, ID, T, N> =
    Supply<<N as listener::raw::Backing>::Slots<UnsafeCell<T>>, Gate<'d, UnsafeCell<T>, ID>>;
pub(in crate::network::listener) struct Arena<
    'd,
    ID: Identity,
    B: data::raw::Payload<'d>,
    K: Copy,
    N: Native<'d>,
> {
    direct: DirectSupply<'d, ID, Flight<B, K, B::Position>, N>,
    pub(in crate::network::listener) headers: Gate<'d, Header, ID>,
}

impl<'d, ID: Identity, B: data::raw::Payload<'d>, K: Copy, N: Native<'d>> Arena<'d, ID, B, K, N> {
    pub(in crate::network::listener) fn try_new<M: exec::Mode>(
        shape: Geometry<M>,
        lanes: table::Capacity,
        driver: driver::Reference<'d>,
    ) -> Result<(Self, demand::Setup<listener::Reserve<M>>), alloc::Error> {
        let (setup, direct, headers) = shape.into_parts();
        let direct = N::provision::<UnsafeCell<Flight<B, K, B::Position>>>(direct, lanes.count())?;
        let (count, h_lanes) = match headers {
            Some(count) => (count.get(), Some(lanes)),
            None => (0, None),
        };
        let headers = recycle::Store::try_new(capacity::Count::new(count))?;
        let direct = match direct {
            Some(Either::Left(slots)) => Supply::Full(slots),
            Some(Either::Right(store)) => {
                Supply::Pooled(Gate::try_new(store, driver, Some(lanes))?)
            }
            None => Supply::Absent,
        };
        let headers = Gate::try_new(headers, driver, h_lanes)?;
        Ok((Self { direct, headers }, setup))
    }

    pub(in crate::network::listener) fn headers_for<M: exec::Mode>(
        &self,
    ) -> Option<&Gate<'d, Header, ID>> {
        (const {
            matches!(M::EXECUTION, exec::Execution::Fallible)
                || <listener::Reserve<M> as demand::Mode>::MAY_QUEUE
        })
        .then_some(&self.headers)
    }

    fn cancel_head<M: exec::Mode>(&self, lane: Physical<'d, ID>, target: ready::Target<'d>) {
        if let Some(headers) = self.headers_for::<M>()
            && let Some(member) = headers.member(lane)
        {
            member.cancel(target);
        }
    }

    pub(in crate::network::listener) fn cancel_wait<M: exec::Mode>(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) -> ControlFlow<()> {
        let direct = self.cancel_body(lane, target);
        self.cancel_head::<M>(lane, target);
        direct
    }

    pub(in crate::network::listener) fn unqueued<M: exec::Mode>(
        &self,
        cause: Deferred,
        physical: Physical<'d, ID>,
        target: ready::Target<'d>,
        lane: credit::Lane<'_, 'd, credit::Ready<'d>>,
        token: &mut region::Token<region::Identity<'d>>,
    ) -> Option<write::Deferred> {
        let wait = match cause {
            Deferred::Absent => {
                self.cancel_head::<M>(physical, target);
                None
            }
            Deferred::Busy => match self.cancel_wait::<M>(physical, target) {
                ControlFlow::Continue(()) => Some(write::Deferred::OrderedDrain),
                ControlFlow::Break(()) => None,
            },
            Deferred::Capacity => Some(write::Deferred::Capacity),
        };
        lane.cancel(token);
        wait
    }
    /// # Safety
    /// The key is the vacancy admitted from this listener and its fixed lane extent.
    pub(in crate::network::listener) unsafe fn home(
        &self,
        key: Key<'d, ID>,
    ) -> Option<memory::raw::DirectSlot<'d, B, K>> {
        let Supply::Full(cells) = &self.direct else {
            return None;
        };
        Some(memory::raw::DirectSlot {
            home: unsafe { N::home(cells, key.index().into_usize()) }?,
        })
    }

    pub(in crate::network::listener) fn select<
        'w,
        W: wire::Spec + 'w + 'd,
        M: exec::Mode,
        const GRANTS: usize,
    >(
        &self,
        source: &direct::Open<'_, 'w, 'd, ID, W, N>,
        pending: egress::Pending,
        send: &mut state::Send<'d, B, K>,
    ) -> Selection<'_, 'd, ID, Flight<B, K, B::Position>, N, GRANTS>
    where
        'd: 'w,
    {
        let mut grant = if flow::current(&source.status(), send, pending) != flow::Flow::Clear {
            Err(Deferred::Busy)
        } else if GRANTS == 0 && send.home.get().is_some() {
            Ok(None)
        } else {
            match &self.direct {
                Supply::Full(slots) if GRANTS != 0 => Ok(Some(listener::raw::Full::new(slots))),
                Supply::Full(slots) if N::RECYCLED => {
                    // SAFETY: eager selection established this admitted row's vacancy above.
                    let full = listener::raw::Full::<_, N>::new(slots);
                    unsafe { full.bind::<true>(&mut send.home) };
                    Ok(None)
                }
                Supply::Pooled(_) if GRANTS != 0 && send.home.get().is_some() => Ok(None),
                Supply::Pooled(gate) => {
                    let (key, target) = source.route();
                    let physical = Physical::bind(key);
                    // SAFETY: this pool admits the same complete listener lane extent.
                    let member = unsafe { gate.bind(physical) };
                    self.cancel_head::<M>(physical, target);
                    let Some(lease) = member.claim(target) else {
                        return Err((Deferred::Capacity, physical, target));
                    };
                    send.home.insert(memory::raw::DirectSlot {
                        home: lease.into_raw().cast(),
                    });
                    return Ok([const { None }; GRANTS]);
                }
                Supply::Full(_) | Supply::Absent => Err(Deferred::Absent),
            }
        }
        .map_err(|cause| {
            let (key, target) = source.route();
            (cause, Physical::bind(key), target)
        })?;
        if self.headers_for::<M>().is_some() {
            let (key, target) = source.route();
            self.cancel_head::<M>(Physical::bind(key), target);
        }
        Ok([(); GRANTS].map(|()| grant.take()))
    }

    pub(in crate::network::listener) fn cancel_body(
        &self,
        lane: Physical<'d, ID>,
        target: ready::Target<'d>,
    ) -> ControlFlow<()> {
        match &self.direct {
            Supply::Full(_) => {}
            Supply::Pooled(gate) => {
                // SAFETY: pooled gates use the same full extent as the admitted listener lane.
                unsafe { gate.bind(lane) }.cancel(target);
            }
            Supply::Absent => return ControlFlow::Break(()),
        }
        ControlFlow::Continue(())
    }

    /// # Safety
    /// This admitted direct slot has no native reader.
    pub(in crate::network::listener) unsafe fn release(
        &self,
        home: &mut mem::raw::Storage<memory::raw::DirectSlot<'d, B, K>>,
    ) {
        let gate = match &self.direct {
            Supply::Pooled(gate) => Some(gate),
            Supply::Full(_) if N::RECYCLED => None,
            _ => return,
        };
        let (slot, _) = unsafe { home.occupy() }.take();
        // SAFETY: this supply issued the sole lease and its last reader has retired.
        let lease = unsafe { pool::raw::Unique::from_raw(slot.home.cast()) };
        if let Some(gate) = gate {
            unsafe { gate.recycle(lease) };
        }
    }

    /// # Safety
    /// The original row has no published direct send or native reader.
    pub(in crate::network::listener) unsafe fn detach(
        &self,
        home: &mut mem::raw::Storage<memory::raw::DirectSlot<'d, B, K>>,
    ) {
        if home.get().is_some() {
            // SAFETY: this quiescent row still owns the installed slot.
            unsafe { self.release(home) };
        }
    }
}

pub(in crate::network::listener) enum Deferred {
    Absent,
    Busy,
    Capacity,
}

pub(in crate::network::listener) struct Lease<T> {
    pub(in crate::network::listener) entry: NonNull<pool::raw::Entry<T>>,
}

pub struct Owned {
    pub(in crate::network::listener) slot: Lease<memory::Header>,
    pub(in crate::network::listener) len: memory::NonZero,
}

// SAFETY: the native owner retains this initialized header until release.
unsafe impl<'d> data::raw::Payload<'d> for Owned {
    type Position = ();
    type Cursor<'a>
        = &'a [u8]
    where
        Self: 'a;

    fn len(&self) -> usize {
        self.len.transfer().widen().get()
    }

    fn measure<const WIRE: bool>(&self) -> (usize, hold::Charge) {
        let len = self.len();
        (
            if WIRE { len } else { 0 },
            hold::Charge::from_owner(len, memory::WRITE_BUF_CAP),
        )
    }

    fn extent<const WIRE: bool>(&self) -> Charge {
        let wire = if WIRE { self.len() } else { 0 };
        Charge::new(
            WireBytes::new(wire),
            ResidentSize::new(memory::WRITE_BUF_CAP),
        )
    }

    unsafe fn resume(&self, _: &mut Self::Position, offset: data::Offset) -> Self::Cursor<'_> {
        let header = self.slot.entry.cast::<memory::Header>();
        // SAFETY: the sole reservation retains the initialized prefix and resume admits its offset.
        unsafe {
            header
                .as_ref()
                .bytes
                .get_unchecked(offset.get()..self.len())
                .assume_init_ref()
        }
    }
}

struct Wait<'d, T> {
    key: Cell<MaybeUninit<ready::Retained<'d>>>,
    grant: Cell<MaybeUninit<Lease<T>>>,
}

pub(in crate::network::listener) struct Gate<'d, T, ID: Identity> {
    permits: array::raw::Block<depot::raw::Node<Wait<'d, T>>, capacity::Count, links::raw::Chain>,
    store: recycle::Store<T>,
    owner: driver::Reference<'d>,
    index: PhantomData<fn(Physical<'d, ID>) -> Physical<'d, ID>>,
}

pub(in crate::network::listener) struct Member<'a, 'd, T, ID: Identity> {
    gate: &'a Gate<'d, T, ID>,
    index: links::Index,
}

impl<'d, T, ID: Identity> Gate<'d, T, ID> {
    pub(in crate::network::listener) fn try_new(
        store: recycle::Store<T>,
        owner: driver::Reference<'d>,
        lanes: Option<table::Capacity>,
    ) -> Result<Self, alloc::Error> {
        let capacity = lanes.map_or(capacity::Count::new(0), |lanes| lanes.count());
        let mut fill = array::raw::Fill::new(array::raw::Block::try_new(
            capacity,
            links::raw::Chain::new(),
        )?);
        let permits = loop {
            fill = match fill.next() {
                ControlFlow::Continue(vacant) => {
                    let i = vacant.index();
                    let wait = Wait {
                        key: Cell::new(MaybeUninit::uninit()),
                        grant: Cell::new(MaybeUninit::uninit()),
                    };
                    vacant.insert(depot::raw::Node::vacant(wait, i as u32, u32::MAX))
                }
                ControlFlow::Break(block) => break block,
            };
        };
        Ok(Self {
            permits,
            store,
            owner,
            index: PhantomData,
        })
    }

    pub(in crate::network::listener) fn member(
        &self,
        lane: Physical<'d, ID>,
    ) -> Option<Member<'_, 'd, T, ID>> {
        let index = links::Index::from(lane.lane().index());
        (index.get() < self.permits.len()).then_some(Member { gate: self, index })
    }

    /// # Safety
    /// This gate was provisioned for the listener table that admitted `lane`.
    unsafe fn bind(&self, lane: Physical<'d, ID>) -> Member<'_, 'd, T, ID> {
        Member {
            gate: self,
            index: links::Index::from(lane.lane().index()),
        }
    }

    fn resume(&self, slot: Lease<T>) -> pool::raw::Unique<'_, T> {
        // SAFETY: the returned sole lease names this live pool and has no remaining native reader.
        unsafe { pool::raw::Unique::from_raw(slot.entry) }
    }

    pub(in crate::network::listener) fn wake(&self, slot: Lease<T>) {
        // SAFETY: the returned native reservation belongs to this gate.
        unsafe { self.recycle(self.resume(slot)) };
    }

    /// # Safety
    /// Only the issuing gate may retain this reservation for a waiting connection.
    pub(in crate::network::listener) unsafe fn recycle(&self, slot: pool::raw::Unique<'_, T>) {
        let queued = self.permits.state();
        while let Some(index) = queued.first() {
            // SAFETY: the FIFO head retains this initialized key through the synchronous ready update.
            let node = unsafe { self.permits.get_unchecked(index.get()) };
            let active = self
                .owner
                .ready()
                .try_activate(unsafe { node.key.get().assume_init() });
            let detached = unsafe {
                queued.detach_hook::<true, 0, _>(self.permits.as_ref(), index, node.hook())
            }
            .0;
            if active.is_ok() {
                node.grant.set(MaybeUninit::new(Lease {
                    entry: slot.into_raw(),
                }));
                detached.park();
                return;
            }
            detached.idle();
        }
    }
}

impl<'a, 'd, T, ID: Identity> Member<'a, 'd, T, ID> {
    fn node(&self) -> &depot::raw::Node<Wait<'d, T>> {
        // SAFETY: the member borrows the fixed block that admitted its index.
        unsafe { self.gate.permits.get_unchecked(self.index.get()) }
    }

    fn take(&self, node: &depot::raw::Node<Wait<'d, T>>) -> Option<Lease<T>> {
        node.hook().try_unpark(self.index)?;
        // SAFETY: the consumed parked hook owns the single initialized grant.
        Some(unsafe { (*node.grant.as_ptr()).assume_init_read() })
    }

    fn cancel(self, target: ready::Target<'d>) {
        let node = self.node();
        let linked = self.index.is_linked(node.hook());
        if (linked || node.hook().next_index() == Some(self.index))
            && unsafe { node.key.get().assume_init() } == target.key()
        {
            if linked {
                let permits = &self.gate.permits;
                unsafe {
                    permits.state().detach_hook::<false, 0, _>(
                        permits.as_ref(),
                        self.index,
                        node.hook(),
                    )
                }
                .0
                .idle();
            } else if let Some(slot) = self.take(node) {
                self.gate.wake(slot);
            }
        }
    }

    pub(in crate::network::listener) fn claim(
        self,
        target: ready::Target<'d>,
    ) -> Option<pool::raw::Unique<'a, T>> {
        let node = self.node();
        let key = target.key();
        let permits = &self.gate.permits;
        if self.index.is_linked(node.hook()) {
            // SAFETY: a linked node retains its initialized key.
            if unsafe { node.key.get().assume_init() } != key {
                node.key.set(MaybeUninit::new(key));
                unsafe {
                    permits
                        .state()
                        .rotate::<0, _>(permits.as_ref(), self.index, node.hook(), false)
                };
            }
        } else if let Some(slot) = self.take(node) {
            return Some(self.gate.resume(slot));
        } else if let Some(slot) = self.gate.store.take() {
            return Some(slot);
        } else {
            node.key.set(MaybeUninit::new(key));
            unsafe {
                permits
                    .state()
                    .link_back::<0, _>(permits.as_ref(), self.index, node.hook())
            };
        }
        None
    }
}
