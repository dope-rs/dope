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
    route::{Identity, indices::SlotIndex, table},
    schedule::maint,
};
use o3::depot::{self, capacity, index::Initialized, queue::indexed::fifo::store};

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
    slab: &mut table::Slab<T, ID>,
    index: pool::Physical<'_, ID>,
) -> Option<table::Key<ID>> {
    Some(
        table::Slab::allocated(physical(slab.access(), index))
            .ok()?
            .key(),
    )
}

fn physical<O, ID: Identity>(
    owner: O,
    index: pool::Physical<'_, ID>,
) -> depot::raw::Proof<(O, SlotIndex), capacity::Physical> {
    // SAFETY: the queue and original slab share the capacity in which this link was installed.
    unsafe { depot::raw::Proof::new((owner, index.lane())) }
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
    let mut rows = round.slab.rows();
    let live = loop {
        let Chain { head, tail } = round.topology?;
        let _permit = work.permit()?;
        let node = entry(round.queue, head).state();
        round.topology = node.next.take().map(|head| Chain { head, tail });
        match storage::raw::Row::allocated(physical(rows, head)) {
            Ok(live) => {
                node.state.set(State::Claimed);
                round.queue.claimed.set(Some(head));
                break live;
            }
            Err(vacant) => {
                rows = vacant;
                node.state.set(State::Idle);
            }
        }
    };
    Some(live.select(round.keys))
}
