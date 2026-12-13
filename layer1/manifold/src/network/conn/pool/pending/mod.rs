use crate::network::{Setup, Shared};
use crate::network::{
    conn::pool::{
        self,
        recv::{input, storage},
    },
    wire,
};
use dope_core::driver::{
    route::{
        Identity, KeyTag,
        table::{self, conn},
    },
    schedule::maint,
};
use node::{Node, State};
use std::{cell, mem};

pub(super) mod node;

pub(crate) struct Queue<'d, ID: Identity> {
    nodes: Shared<'d, ID, pool::Pending<'d, ID>>,
    topology: cell::Cell<Option<Chain<'d, ID>>>,
    draining: cell::Cell<bool>,
    claimed: cell::Cell<Option<pool::Physical<'d, ID>>>,
    capacity_claim: cell::Cell<Option<pool::Physical<'d, ID>>>,
}

#[derive(Clone, Copy)]
struct Chain<'d, ID: Identity> {
    head: pool::Physical<'d, ID>,
    tail: pool::Physical<'d, ID>,
}

#[derive(Clone, Copy)]
/// Wakes the occupied slot for the duration of its loan.
pub struct Handle<'a, 'd, ID: Identity = KeyTag<0>> {
    queue: &'a Queue<'d, ID>,
    index: pool::Physical<'d, ID>,
}

impl<'d, ID: Identity> Queue<'d, ID> {
    pub(super) fn claimed(&self, capacity: conn::Capacity) -> Option<pool::Physical<'d, ID>> {
        let head = self.claimed.get()?;
        table::Capacity::from(capacity)
            .contains(head.position().into_index().into())
            .then_some(head)
    }

    pub(super) fn new(nodes: Shared<'d, ID, pool::Pending<'d, ID>>) -> Self {
        Self {
            nodes,
            topology: cell::Cell::new(None),
            draining: cell::Cell::new(false),
            claimed: cell::Cell::new(None),
            capacity_claim: cell::Cell::new(None),
        }
    }

    pub(crate) fn bound(&self, key: pool::Key<'d, ID>) -> Handle<'_, 'd, ID> {
        Handle {
            queue: self,
            index: key.physical(),
        }
    }

    pub(crate) fn retire(&self, key: pool::Key<'d, ID>) {
        let index = key.physical();
        let node = self.clear_wait(index);
        if matches!(node.state.get(), State::Awakened) {
            node.state.set(State::Claimed);
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.topology.get().is_none() && !self.draining.get()
    }

    pub(crate) fn has_waiting(&self) -> bool {
        !self.nodes.is_empty()
    }

    pub(crate) fn release_send(&self) {
        if self.capacity_claim.get().is_some() {
            return;
        }
        let Some((index, node)) = self.nodes.pop() else {
            return;
        };
        self.capacity_claim.set(Some(index));
        node.capacity.set(true);
        self.wake(index, node);
    }

    fn clear_wait(&self, index: pool::Physical<'d, ID>) -> &Node<'d, ID> {
        let slot = self.nodes.entry(index);
        slot.clear::<0>();
        let node = slot.state();
        node.capacity.set(false);
        self.end_capacity(index);
        node
    }

    fn end_capacity(&self, index: pool::Physical<'d, ID>) {
        if let Some(held) = self.capacity_claim.get()
            && held.position() == index.position()
        {
            self.capacity_claim.set(None);
        }
    }

    fn wake(&self, index: pool::Physical<'d, ID>, node: &Node<'d, ID>) {
        match node.state.get() {
            State::Idle => self.enqueue(index, node),
            State::Queued | State::Awakened => {}
            State::Claimed => node.state.set(State::Awakened),
        }
    }

    fn enqueue(&self, index: pool::Physical<'d, ID>, node: &Node<'d, ID>) {
        node.next.set(None);
        node.state.set(State::Queued);
        let chain = match self.topology.get() {
            None => Chain {
                head: index,
                tail: index,
            },
            Some(Chain { head, tail }) => {
                self.nodes.entry(tail).state().next.set(Some(index));
                Chain { head, tail: index }
            }
        };
        self.topology.set(Some(chain));
    }
}

impl<ID: Identity> Handle<'_, '_, ID> {
    /// Synchronizes this exact generation's shared-send-capacity wait.
    pub fn wait_send<W: wire::Spec>(self, waiting: bool) {
        if !W::SEND_CAN_WAIT {
            return;
        }
        if waiting {
            let slot = self.queue.nodes.entry(self.index);
            slot.state().capacity.set(false);
            slot.push_if_idle::<0>();
        } else {
            self.queue.clear_wait(self.index);
        }
    }

    /// Retains a resource wake until its send attempt runs, including across
    /// an unrelated receive barrier. Ordinary pending work does not imply it.
    pub fn has_capacity(self) -> bool {
        self.queue.nodes.entry(self.index).state().capacity.get()
    }

    pub fn wake(self) {
        let node = self.queue.nodes.entry(self.index).state();
        self.queue.wake(self.index, node);
    }
}

const _: () = {
    assert!(mem::size_of::<Queue<'static, KeyTag<0>>>() == 6 * mem::size_of::<u64>());
    assert!(mem::size_of::<Handle<'static, 'static, KeyTag<0>>>() == 2 * mem::size_of::<usize>());
};

pub(crate) struct Round<'a, 'w, 'd: 'w, ID, W, S, M, C = (), N = Setup<'d>>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    queue: &'a Queue<'d, ID>,
    topology: Option<Chain<'d, ID>>,
    slab: &'a mut pool::Resident<'w, 'd, ID, W, S, M, C, N>,
}

impl<'a, 'w, 'd, ID, W, S, M, C, N> Round<'a, 'w, 'd, ID, W, S, M, C, N>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    pub(crate) fn new(
        queue: &'a Queue<'d, ID>,
        slab: &'a mut pool::Resident<'w, 'd, ID, W, S, M, C, N>,
        runtime: &W::Runtime<'w, 'd, ID>,
    ) -> Option<Self> {
        if queue.draining.get() {
            return None;
        }
        if queue.has_waiting() && W::has_capacity(runtime) {
            queue.release_send();
        }
        let chain = queue.topology.take()?;
        queue.draining.set(true);
        Some(Self {
            queue,
            topology: Some(chain),
            slab,
        })
    }
    fn finish_claim(&mut self) {
        let Some(index) = self.queue.claimed.take() else {
            return;
        };
        self.queue.end_capacity(index);
        let node = self.queue.nodes.entry(index).state();
        if matches!(node.state.replace(State::Idle), State::Awakened) {
            self.queue.enqueue(index, node);
        }
    }

    pub(crate) fn next(
        &mut self,
        work: maint::Work<'_, 'd>,
    ) -> Option<pool::Selected<'_, 'w, 'd, ID, W, S, M, C, N>> {
        self.finish_claim();
        let mut rows = self.slab.access();
        loop {
            let Chain { head, tail } = self.topology?;
            let _permit = work.permit()?;
            let node = self.queue.nodes.entry(head).state();
            self.topology = node.next.take().map(|head| Chain { head, tail });
            match rows.select(head) {
                Ok((entry, columns)) => {
                    node.state.set(State::Claimed);
                    self.queue.claimed.set(Some(head));
                    return Some(storage::Row::new(entry, columns).select());
                }
                Err(vacant) => {
                    rows = vacant;
                    node.state.set(State::Idle);
                }
            }
        }
    }
}

impl<'w, 'd, ID, W, S, M, C, N> Drop for Round<'_, 'w, 'd, ID, W, S, M, C, N>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    fn drop(&mut self) {
        self.finish_claim();
        if let Some(mut chain) = self.topology {
            if let Some(next) = self.queue.topology.get() {
                let tail = self.queue.nodes.entry(chain.tail).state();
                tail.next.set(Some(next.head));
                chain.tail = next.tail;
            }
            self.queue.topology.set(Some(chain));
        }
        self.queue.draining.set(false);
    }
}
