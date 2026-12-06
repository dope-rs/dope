use std::{
    cell::UnsafeCell,
    mem::{self, ManuallyDrop},
};

use dope_core::driver::route::Identity;
use o3::depot::queue::{links, tagged};

use crate::{
    client::attempt::{self, queue::storage::Resident},
    network::conn::pool,
};

mod table;
pub(in crate::client::attempt::queue) use table::Table;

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
    phase: Phase,
    pending: Pending,
    queued: ManuallyDrop<Queued<T>>,
    bound: ManuallyDrop<Bound<'d, ID>>,
}

#[derive(Clone, Copy)]
#[repr(u32)]
pub(in crate::client::attempt::queue) enum Phase {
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
pub(in crate::client::attempt::queue) enum Pending {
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

    pub(in crate::client::attempt::queue) fn phase(&self) -> Phase {
        // SAFETY: every variant has the same initialized repr(C) header.
        unsafe { self.phase }
    }

    pub(in crate::client::attempt::queue) fn done(&mut self) {
        self.pending = Pending::Done;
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

    pub(in crate::client::attempt::queue) fn connect(&mut self) -> attempt::Connection<()> {
        if matches!(self.phase(), Phase::Submitted) {
            self.pending = Pending::Connected;
            attempt::Connection::Applied(())
        } else {
            attempt::Connection::Stale
        }
    }
}

/// The hook remains disjoint from the exclusively borrowed attempt payload.
pub(in crate::client::attempt::queue) struct Node<'d, T: dope_net::Transport, ID: Identity> {
    pub(in crate::client::attempt::queue) hook: tagged::raw::Hook,
    value: UnsafeCell<Entry<'d, T, ID>>,
}

impl<'d, T: dope_net::Transport, ID: Identity> Node<'d, T, ID> {
    pub(in crate::client::attempt::queue::storage) fn new(
        index: links::Index,
        value: Entry<'d, T, ID>,
    ) -> Self {
        Self {
            hook: tagged::raw::Hook::new(index),
            value: UnsafeCell::new(value),
        }
    }

    pub(in crate::client::attempt::queue) fn state<'a>(
        entry: &'a mut Resident<'_, 'd, T, ID>,
    ) -> &'a mut Entry<'d, T, ID> {
        // SAFETY: the resident excludes payload reentry; neighbor edits only project disjoint hooks.
        unsafe { &mut *entry.get().value.get() }
    }
}

const _: () = {
    use std::mem;

    use dope_core::driver::route::KeyTag;
    use dope_net::tcp::Tcp;

    assert!(mem::size_of::<Node<'static, Tcp, KeyTag<0>>>() == 72);
    assert!(mem::align_of::<Node<'static, Tcp, KeyTag<0>>>() == 8);
};
