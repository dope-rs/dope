use crate::network::conn::pool::pending::{
    Chain, Queue, Round,
    node::{Node, State},
};
use crate::network::{
    conn::pool::{
        self,
        recv::{input, storage},
    },
    wire,
};
use dope_core::driver::{
    route::{Identity, table},
    schedule::maint,
};
use o3::depot::{self, index::Initialized, queue::indexed::fifo::store};

pub(super) fn entry<'a, 'd, ID: Identity>(
    queue: &'a Queue<'d, ID>,
    index: pool::Physical<'d, ID>,
) -> store::Entry<'a, (), Node<'d, ID>, 1, ()> {
    // SAFETY: every wake starts with a published key in this queue or an existing link in it.
    unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((
            &queue.nodes,
            index.lane().index().into_usize(),
        ))
    }
    .into()
}

pub(super) fn pop_waiter<'a, 'd, ID: Identity>(
    queue: &'a Queue<'d, ID>,
) -> Option<(pool::Physical<'d, ID>, &'a Node<'d, ID>)> {
    let (slot, ()) = queue.nodes.queue::<0>().next()?;
    // SAFETY: this original queue was allocated within the route's admitted slot domain.
    let index = unsafe { depot::raw::Compact::from_raw(slot.index() as u32) };
    Some((index, slot.state()))
}

pub(super) fn current<ID: Identity, T>(
    slab: &table::Slab<T, ID>,
    index: pool::Physical<'_, ID>,
) -> Option<table::Key<ID>> {
    // SAFETY: the queue and original slab share the capacity in which this link was installed.
    table::Slab::current(unsafe { depot::raw::Proof::new((slab, index.lane())) })
}

pub(super) fn claim<'a, 'w, 'd: 'w, ID, W, S, M, C, N>(
    round: &'a mut Round<'_, 'w, 'd, ID, W, S, M, C, N>,
    work: maint::Work<'_, 'd>,
) -> Option<pool::Selected<'a, 'w, 'd, ID, W, S, M, C, N>>
where
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    M: input::Mode<W>,
{
    let key = loop {
        let Chain { head, tail } = round.topology?;
        let _permit = work.permit()?;
        let node = entry(round.queue, head).state();
        round.topology = node.next.take().map(|head| Chain { head, tail });
        match current(&round.slab.slab, head) {
            Some(key) => {
                node.state.set(State::Claimed);
                round.queue.claimed.set(Some(head));
                break key;
            }
            None => node.state.set(State::Idle),
        }
    };
    // SAFETY: the scan just selected this live key from the same exclusive table.
    let current = unsafe { depot::raw::Proof::new((&mut *round.slab, key)) };
    Some(storage::raw::Row::claim(current, round.keys))
}
