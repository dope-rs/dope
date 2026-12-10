use crate::network::conn::setup::Native;
use crate::network::{
    conn::egress::{self, exec, metadata::pool::store::index::Index, reserve},
    listener::{
        self, Queue,
        conn::{
            NativeEgress,
            write::{End, HEADER_CAPACITY},
        },
        writer::memory,
    },
    wire,
};
use dope_core::driver::{route::Identity, schedule::app};
use dope_net::link::egress::{Geometry, data};
use o3::{
    base::{Either, cell::region, num::bounded},
    buffer::{resident::bound, write},
    mem,
};
use std::mem::{ManuallyDrop, MaybeUninit};
use std::ops::ControlFlow;

type Queued<Slots> = (listener::raw::Lease<memory::Header>, Slots, egress::Pending);

pub(super) enum Storage<'a, 'd: 'a, Q: reserve::Geometry, G: bound::Bound>
where
    Q::Slots<'d>: 'a,
{
    Direct,
    Queued(G::Stored<'a, Queued<Q::Slots<'d>>>),
}

const UNBOUND: usize = usize::MAX;
const _: () = assert!(HEADER_CAPACITY < UNBOUND && HEADER_CAPACITY <= u32::MAX as usize);

#[repr(C)]
union Custody<F, S> {
    grant: ManuallyDrop<F>,
    bound: ManuallyDrop<S>,
}

#[repr(C)]
pub(super) struct Place<F, S> {
    written: usize,
    custody: Custody<F, S>,
}

impl<F, S> Place<F, S> {
    pub(super) const fn full(grant: F) -> Self {
        Self {
            written: UNBOUND,
            custody: Custody {
                grant: ManuallyDrop::new(grant),
            },
        }
    }

    pub(super) const fn bound(storage: S) -> Self {
        Self {
            written: 0,
            custody: Custody {
                bound: ManuallyDrop::new(storage),
            },
        }
    }

    /// # Safety
    /// An eager turn already owns its bound output.
    pub(super) unsafe fn entry<const LAZY: bool>(
        &mut self,
    ) -> ControlFlow<(&mut S, &mut usize), &mut Self> {
        if LAZY && self.written == UNBOUND {
            ControlFlow::Continue(self)
        } else {
            ControlFlow::Break((unsafe { &mut *self.custody.bound }, &mut self.written))
        }
    }

    /// # Safety
    /// The output remains bound throughout this exclusive loan.
    pub(super) unsafe fn ready(&mut self) -> &mut S {
        unsafe { &mut self.custody.bound }
    }

    /// # Safety
    /// An eager turn already owns its bound output.
    pub(super) unsafe fn written<const LAZY: bool>(
        &self,
    ) -> bounded::raw::U32<0, { HEADER_CAPACITY as u32 }> {
        let written = self.written;
        unsafe {
            length(if LAZY && written == UNBOUND {
                0
            } else {
                written
            })
        }
    }
}

/// # Safety
/// The cursor is within this output's admitted header capacity.
pub(super) unsafe fn length(written: usize) -> bounded::raw::U32<0, { HEADER_CAPACITY as u32 }> {
    unsafe { bounded::raw::U32::from_proven(written as u32) }
}

impl<'a, 'd: 'a, Q: reserve::Geometry, G: bound::Bound> Storage<'a, 'd, Q, G> {
    /// # Safety
    /// The cursor belongs to this output and describes its initialized prefix.
    pub(super) unsafe fn header<'slot, B: data::raw::Payload<'d>, K: Copy>(
        &'slot mut self,
        home: &'slot mut mem::raw::Storage<memory::raw::DirectSlot<'d, B, K>>,
        written: &'slot mut usize,
    ) -> write::raw::Slice<'slot, &'slot mut usize> {
        let bytes = match self {
            Self::Direct => unsafe { &mut memory::raw::DirectSlot::flight(home).header.bytes },
            Self::Queued(queued) => {
                let (header, _, _) = G::get_mut(queued);
                unsafe { &mut (*header.entry.cast::<memory::Header>().as_ptr()).bytes }
            }
        };
        unsafe { write::raw::Slice::from_parts(bytes, written) }
    }
}

/// # Safety
/// The queue owns this unpublished first slot and its prefix credit.
pub(super) unsafe fn queue_prefix<'d, Q, B, K, M>(
    token: &mut region::Token<region::Identity<'d>>,
    queue: Queue<'_, 'd, B, K, M>,
    first: Index<'d>,
    header: listener::raw::Lease<memory::Header>,
    len: memory::NonZero,
) where
    Q: reserve::Geometry,
    B: data::raw::Payload<'d>,
    K: Copy,
    M: exec::Mode,
{
    let node = queue.pool.store.node(first);
    token.borrow_mut(&node.cell).value.write((
        Either::Left(listener::raw::Owned { slot: header, len }),
        MaybeUninit::uninit(),
    ));
    // SAFETY: the caller has retained the unpublished prefix slot and its charge.
    unsafe { queue.publish(token, first, node, Geometry::new(len.transfer(), Q::PREFIX)) };
}

pub(super) fn queue_commit<'w, 'd: 'w, ID, W, B, K, N>(
    native: &mut NativeEgress<'_, 'w, 'd, ID, W, B, K, N>,
    work: app::Lease<'_, 'd>,
    end: End,
) where
    ID: Identity,
    W: wire::Spec + 'w + 'd,
    B: data::raw::Payload<'d>,
    K: Copy,
    N: Native<'d>,
{
    let _permit = work.commit();
    end.apply(native.source);
    native.pending.wake();
}
/// # Safety
/// This vacant claim owns the full grant selected for this row and arena.
pub(super) unsafe fn bind<'b, 'slot, 'a, 'd: 'a, Q, G, B, K, N>(
    place: &'b mut super::Placement<'a, 'd, B, K, N, Q, G>,
    home: &'slot mut mem::raw::Storage<memory::raw::DirectSlot<'d, B, K>>,
) -> (&'b mut usize, &'slot mut memory::Flight<B, K, B::Position>)
where
    Q: reserve::Geometry,
    G: bound::Bound,
    B: data::raw::Payload<'d>,
    K: Copy,
    N: Native<'d>,
{
    // SAFETY: the unbound phase owns the live grant until it is consumed here.
    let grant = unsafe { ManuallyDrop::take(&mut place.custody.grant) };
    let slot = unsafe { grant.bind::<false>(home) };
    place.custody.bound = ManuallyDrop::new(Storage::Direct);
    place.written = 0;
    (&mut place.written, unsafe { slot.into_mut().flight_at() })
}
