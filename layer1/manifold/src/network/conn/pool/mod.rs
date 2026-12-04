use crate::network::conn::egress::storage::Storage;
use o3::base::num::Epoch;
use std::mem::ManuallyDrop;

use crate::network::{
    conn::{Rearm, egress::reserve::demand, slot::types},
    wire,
};
use dope_core::driver::{
    receive::credit::Take,
    retained::flight,
    route::{self, Identity, lease},
    schedule::ready,
};
use dope_net::link::egress::data;
use o3::depot::arena::slab::external::errors;

use crate::network::conn::pool::recv::{
    input,
    storage::{queue::Ops as _, tail},
};
use crate::network::wire::receive::{
    Policy,
    reserve::{self, Kind as _},
};

pub mod change;
mod key;
pub mod outbound;
pub mod pending;
mod physical;
pub mod recv;
pub mod send;
pub use key::Key;
pub(crate) use key::Keyspace;
pub use physical::Physical;

type Resident<'w, 'd, ID, W, S, M, C = ()> = tail::Table<
    ManuallyDrop<types::Entry<'w, 'd, ID, W, S>>,
    ID,
    <<M as input::Mode<W>>::Kind as input::Kind<W>>::Tail<'w, 'd>,
    recv::State<
        'd,
        <<<W as wire::Spec>::Receive as Policy<W>>::Reserve as reserve::Kind<W>>::Store<
            <M as input::Mode<W>>::Storage,
        >,
        C,
    >,
>;

type Admission<'w, 'd, ID, W, S, M, B, K, const IOV: usize, D, O, C = ()> = (
    change::raw::Prepared<'w, 'd, ID, W, S, M, B, K, IOV, D, O, (), C>,
    flight::Need<ID>,
);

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

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C> Drop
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

impl<'w, 'd: 'w, ID, W, S, M, B, K, const IOV: usize, D, O, C>
    Connections<'w, 'd, ID, W, S, M, B, K, IOV, D, O, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
    B: data::raw::Payload<'d>,
    K: Copy,
    D: demand::Mode,
{
    pub(crate) fn is_send_idle(&self) -> bool {
        self.pending.is_empty() && !(self.pending.has_waiting() && W::has_capacity(&self.runtime))
    }

    pub(crate) fn resume_recv(
        &mut self,
        target: route::Target<'d, ID>,
    ) -> Result<ready::Key<'d>, errors::Lookup<Epoch, ID>> {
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
