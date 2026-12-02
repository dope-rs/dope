use std::mem::{self, ManuallyDrop};

use crate::network::connection::pool;
use dope_core::driver::route::Identity;

use crate::client::attempt;

/// Each variant carries its own header, keeping a four-byte-aligned plan next
/// to the tag without adding the binding's eight-byte alignment before it.
#[repr(C)]
struct Queued<T: dope_net::Transport> {
    phase: u32,
    plan: attempt::StreamTarget<T>,
}

#[repr(C)]
struct Bound<'d, ID: Identity> {
    phase: u32,
    key: pool::Key<'d, ID>,
}

#[repr(C)]
pub(in crate::client::attempt::queue) union Entry<'d, T: dope_net::Transport, ID: Identity> {
    pub(super) phase: Phase,
    pub(super) pending: Pending,
    queued: ManuallyDrop<Queued<T>>,
    bound: ManuallyDrop<Bound<'d, ID>>,
}

#[derive(Clone, Copy)]
#[repr(u32)]
pub(super) enum Phase {
    Queued,
    Opening,
    Submitted,
    Connected,
    Active,
    Cancelled,
    Done,
}

/// The phases retained by a live, affine attempt lease.
#[derive(Clone, Copy)]
#[repr(u32)]
pub(super) enum Pending {
    Queued = Phase::Queued as u32,
    Opening = Phase::Opening as u32,
    Submitted = Phase::Submitted as u32,
    Connected = Phase::Connected as u32,
    Done = Phase::Done as u32,
}

impl<'d, T: dope_net::Transport, ID: Identity> Entry<'d, T, ID> {
    pub(in crate::client::attempt::queue) fn queued(plan: attempt::StreamTarget<T>) -> Self {
        const { assert!(!mem::needs_drop::<Queued<T>>()) };
        Self {
            queued: ManuallyDrop::new(Queued {
                phase: Pending::Queued as u32,
                plan,
            }),
        }
    }

    pub(super) fn phase(&self) -> Phase {
        // SAFETY: every variant has the same initialized repr(C) header.
        unsafe { self.phase }
    }

    pub(in crate::client::attempt::queue) fn done(&mut self) {
        self.pending = Pending::Done;
    }

    /// # Safety
    /// The caller consumes lane 0 membership of this exact queued resident.
    pub(in crate::client::attempt::queue) unsafe fn open(&mut self) -> attempt::StreamTarget<T> {
        // SAFETY: lane 0's publication and defer producers store Queued first.
        let queued = unsafe { ManuallyDrop::take(&mut self.queued) };
        self.pending = Pending::Opening;
        queued.plan
    }

    pub(in crate::client::attempt::queue) fn bind(&mut self, key: pool::Key<'d, ID>) {
        const { assert!(!mem::needs_drop::<Bound<'d, ID>>()) };
        *self = Self {
            bound: ManuallyDrop::new(Bound {
                phase: Pending::Submitted as u32,
                key,
            }),
        };
    }

    /// # Safety
    /// The caller consumes lane 1 membership of this exact cancelled resident.
    pub(in crate::client::attempt::queue) unsafe fn cancel(&self) -> pool::Key<'d, ID> {
        // SAFETY: finish is lane 1's sole producer and preserves the binding.
        unsafe { self.bound.key }
    }
}
