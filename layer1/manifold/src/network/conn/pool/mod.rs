use crate::network::conn::egress::storage::Storage;
use o3::base::num::Epoch;
use std::marker;

use crate::network::{
    Receive, Resident, Slot, Store, Tail,
    conn::{Rearm, egress::reserve::demand},
    wire,
};
use dope_core::driver::{
    receive::credit::Take,
    retained::flight,
    route::{self, Identity, indices, lease},
    schedule::ready,
};
use dope_net::link::egress::data;
use o3::depot::arena::slab::external::errors;

use crate::network::wire::receive::{Policy, reserve::Kind as _};
use recv::{input, storage::queue::Ops as _};

pub mod change;
mod key;
pub mod outbound;
pub mod pending;
pub(crate) mod raw;
pub mod recv;
pub mod send;
pub use key::Key;
pub(crate) use key::Keyspace;

/// Intrusive scheduler identity retaining its driver and route brands.
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(transparent)]
pub struct Physical<'d, ID: Identity> {
    lane: indices::SlotIndex,
    brand: marker::PhantomData<route::Target<'d, ID>>,
}

impl<'d, ID: Identity> Physical<'d, ID> {
    /// Projects a live connection key into its branded physical storage lane.
    pub const fn bind(key: Key<'d, ID>) -> Self {
        Self {
            lane: key.lane(),
            brand: marker::PhantomData,
        }
    }

    pub(crate) const fn lane(self) -> indices::SlotIndex {
        self.lane
    }
}

type Lookup<T, ID> = Result<T, errors::Lookup<Epoch, ID>>;

type Selected<'a, 'w, 'd, ID, W, S, M, C> =
    (Slot<'a, 'w, 'd, ID, W, S, M>, Receive<'a, 'd, ID, W, M, C>);

pub(crate) struct Io<'a, 'd, ID: Identity, E, R> {
    pub(crate) flights: &'a flight::raw::Slots<'d, ID>,
    pub(crate) egress: &'a mut E,
    pub(crate) runtime: &'a mut R,
    pub(crate) pending: &'a pending::Queue<'d, ID>,
}

impl<'d, ID: Identity, E, R> Io<'_, 'd, ID, E, R> {
    pub(crate) fn reborrow(&mut self) -> Io<'_, 'd, ID, E, R> {
        Io {
            flights: self.flights,
            egress: self.egress,
            runtime: self.runtime,
            pending: self.pending,
        }
    }
}

type Parts<'a, 'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C> = (
    &'a mut Resident<'w, 'd, ID, W, S, M, C>,
    Io<'a, 'd, ID, Storage<'d, ID, B, K, IOV, D, O>, <W as wire::Spec>::Runtime<'w, 'd, ID>>,
);

type Admission<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C> = Result<
    (
        change::raw::Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>,
        flight::Need<ID>,
    ),
    dope_net::Resource,
>;

pub(crate) struct Connections<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    S,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    const IOV: usize,
    D: demand::Mode,
    O,
    C = (),
> {
    pub(crate) keys: lease::Owner<'d, ID, Keyspace<'d, ID>>,
    pub(crate) flights: flight::raw::Slots<'d, ID>,
    pub(crate) slab: Resident<'w, 'd, ID, W, S, M, C>,
    pub(crate) egress: Storage<'d, ID, B, K, IOV, D, O>,
    pub(crate) runtime: W::Runtime<'w, 'd, ID>,
    pub(crate) pending: pending::Queue<'d, ID>,
}

impl<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C> Drop
    for Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    fn drop(&mut self) {
        self.keys.advance_to(self.slab.next_epoch());
    }
}

impl<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn parts(&mut self) -> Parts<'_, 'w, 'd, ID, W, S, M, B, K, IOV, D, O, C> {
        (
            &mut self.slab,
            Io {
                flights: &self.flights,
                egress: &mut self.egress,
                runtime: &mut self.runtime,
                pending: &self.pending,
            },
        )
    }

    pub(crate) fn is_send_idle(&self) -> bool {
        self.pending.is_empty() && !(self.pending.has_waiting() && W::has_capacity(&self.runtime))
    }

    pub(crate) fn resume_recv(
        &mut self,
        target: route::Target<'d, ID>,
    ) -> Lookup<ready::Key<'d>, ID> {
        let key = Key::from_target(target);
        let Self {
            slab,
            runtime,
            pending,
            ..
        } = self;
        let (mut entry, mut recv) = slab.try_entry(key)?;
        let slot = &mut **entry.get_mut();
        if !slot.is_recv_done() && slot.engine.recv.arm.returned().is_needed() {
            recv.rearm.queue();
        }
        if let Take::Ready(wake) = recv.storage.take_credit() {
            let closing = slot.engine.lifecycle.is_closing();
            if !slot.terminal.is_read_done()
                && slot
                    .engine
                    .recv
                    .resume(closing)
                    .is_some_and(Rearm::is_needed)
                && !recv.storage.has_queued()
            {
                recv.rearm.queue();
            }
            <<W as wire::Spec>::Receive as Policy<W>>::Reserve::returned::<ID>(wake, &mut *runtime);
            if closing {
                pending.bound(key).wake();
            }
        }
        Ok(slot.io().ready_handle().key())
    }
}
