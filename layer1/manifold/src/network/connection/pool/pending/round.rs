use super::{Chain, Detached, Lock, Next, Queue, State, Status, Topology};
use crate::network::connection::egress::reserve::demand;
use crate::network::connection::pool::change::raw::Resident;
use crate::network::connection::pool::recv::input;
use crate::network::connection::pool::recv::storage::tail;
use crate::network::connection::pool::{Connections, recv};
use crate::network::connection::slot::types;
use crate::network::connection::{egress, pool};
use crate::network::wire;
use dope_core::driver::{
    retained::flight,
    route::{Identity, table},
    schedule::maint,
};
use dope_net::link::egress::data;
use o3::depot::raw::Proof;
use std::mem::ManuallyDrop;

pub(crate) struct Round<'a, 'w, 'd: 'w, ID, W, S, M, C = ()>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    queue: &'a Queue<'d, ID>,
    topology: Topology<'d, ID>,
    slab: &'a mut Resident<'w, 'd, ID, W, S, M, C>,
    keys: pool::Keyspace<'d, ID>,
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
    pub(crate) fn ready_round(
        &mut self,
    ) -> Option<(
        Round<'_, 'w, 'd, ID, W, S, M, C>,
        &flight::Slots<'d, ID>,
        &mut egress::Storage<'d, ID, B, K, IOV, D, O>,
        &mut W::Runtime<'w, 'd, ID>,
        &Queue<'d, ID>,
    )> {
        if matches!(self.pending.status.get(), Status::Draining) {
            return None;
        }
        if self.pending.has_waiting() && W::has_send_capacity(&self.runtime) {
            self.pending.release_send();
        }
        let topology @ Topology::Occupied(_) = self.pending.topology.get() else {
            return None;
        };
        self.pending.status.set(Status::Draining);
        self.pending.topology.set(Topology::Empty);
        Some((
            Round {
                queue: &self.pending,
                topology,
                slab: &mut self.slab,
                keys: *self.keys,
            },
            &self.flights,
            &mut self.egress,
            &mut self.runtime,
            &self.pending,
        ))
    }
}

impl<'w, 'd: 'w, ID, W, S, M, C> Round<'_, 'w, 'd, ID, W, S, M, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    fn finish_claim(&mut self) {
        let Lock::Held(index) = self.queue.claimed.replace(Lock::Free) else {
            return;
        };
        self.queue.end_capacity(index);
        let node = self.queue.node(index);
        if matches!(node.state.replace(State::Idle), State::Awakened) {
            self.queue.enqueue(Detached { index, node });
        }
    }

    pub(crate) fn next(
        &mut self,
        work: maint::Work<'_, 'd>,
    ) -> Option<(
        tail::Slot<
            '_,
            ManuallyDrop<types::Connection<'w, 'd, ID, W, S>>,
            ID,
            input::Tail<'w, 'd, W, M>,
        >,
        recv::Borrow<'_, 'd, ID, input::Ingress<W, M>, C>,
    )> {
        self.finish_claim();
        let key = loop {
            let Topology::Occupied(Chain { head, tail }) = self.topology else {
                return None;
            };
            let permit = work.permit()?;
            let node = self.queue.node(head);
            self.topology = match node.next.replace(Next::End) {
                Next::End => Topology::Empty,
                Next::Slot(next) => Topology::Occupied(Chain { head: next, tail }),
            };
            drop(permit);
            let physical = unsafe { Proof::new((&self.slab.slab, head.lane())) };
            match table::Slab::current(physical) {
                Some(key) => {
                    node.state.set(State::Claimed);
                    self.queue.claimed.set(Lock::Held(head));
                    break key;
                }
                None => node.state.set(State::Idle),
            }
        };
        let tail::Table {
            slab,
            tail,
            storage,
        } = &mut *self.slab;
        // The unchanged exclusively borrowed slab just supplied this initialized key.
        let entry = table::Slab::occupied(unsafe { Proof::new((slab, key.slot())) });
        let recv = unsafe { Proof::new((storage, self.keys.bind_table(key))) }.into();
        Some((tail::Slot { entry, tail }, recv))
    }
}

impl<'w, 'd: 'w, ID, W, S, M, C> Drop for Round<'_, 'w, 'd, ID, W, S, M, C>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    fn drop(&mut self) {
        self.finish_claim();
        if let Topology::Occupied(mut chain) = self.topology {
            if let Topology::Occupied(next) = self.queue.topology.get() {
                self.queue.node(chain.tail).next.set(Next::Slot(next.head));
                chain.tail = next.tail;
            }
            self.queue.topology.set(Topology::Occupied(chain));
        }
        self.queue.status.set(Status::Ready);
    }
}
