use crate::conn::Selected;
use crate::conn::stream::state::transmit::log::{
    Group, GroupTag, Node, NodeTag, Position, RetryLedger, journal,
};
use crate::conn::{
    machine::storage::compact,
    output::journals::{self, pools},
    stream::state::transmit::{self, FRAME_FIN, FRAME_HEADER, FRAME_WHOLE, queue},
};
use crate::{
    stream::{outbound::Range, send::Boundary},
    wire::varint,
};
use o3::depot::arena::slab::key;
use o3::depot::capacity::{Count, Reason};
use o3::depot::{self, array, index::Initialized, queue::links};
use std::num::NonZero;

mod pending;
mod scan;
pub(super) use pending::Pending;
pub(in crate::conn) use scan::Scan;

type NodeEntry<'a> = Selected<&'a mut Nodes, key::Handle<NodeTag>, ()>;
type GroupEntry<'a> = Selected<&'a mut Groups, key::Handle<GroupTag>, ()>;
type Nodes = compact::raw::Core<Node, key::Generation<{ u32::MAX }>>;
type Groups = compact::raw::Core<Group, key::Generation<{ u32::MAX }>>;

/// # Safety
/// The index remains initialized in this unchanged node store.
pub(super) unsafe fn node_ref(nodes: &Nodes, at: links::Index) -> (key::Handle<NodeTag>, &Node) {
    let (epoch, value) = compact::raw::Core::project(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((nodes, at))
    });
    (
        key::Handle::from_parts(key::Parts::new(at.raw(), epoch)),
        value,
    )
}

pub(super) unsafe fn group_ref(
    groups: &Groups,
    at: links::Index,
) -> (key::Handle<GroupTag>, &Group) {
    let (epoch, value) = compact::raw::Core::project(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((groups, at))
    });
    (
        key::Handle::from_parts(key::Parts::new(at.raw(), epoch)),
        value,
    )
}

/// The retained core owns each initialized node and both disjoint hooks.
unsafe impl<const PLANE: usize> depot::raw::Hooks<PLANE> for Nodes {
    unsafe fn hook_raw(&self, at: links::Index) -> &links::Hook {
        unsafe { node_ref(self, at) }.1.hook::<PLANE>()
    }
}

/// The retained core owns each initialized group and its disjoint hooks.
unsafe impl<const PLANE: usize> depot::raw::Hooks<PLANE> for Groups {
    unsafe fn hook_raw(&self, at: links::Index) -> &links::Hook {
        unsafe { group_ref(self, at) }.1.hook::<PLANE>()
    }
}

fn unlink_group<const PLANE: usize>(group: &GroupEntry<'_>, queue: &links::raw::Chain) {
    let at = compact::raw::index(group);
    if compact::raw::read(group)
        .hook::<PLANE>()
        .is_linked(at.get())
    {
        unsafe { depot::raw::Hooks::<PLANE>::chain_unlink(&**group.source(), queue, at).idle() };
    }
}

fn next_group(groups: &Groups, nodes: &Nodes, next: Option<links::Index>) -> Option<Position> {
    let at = next?;
    let (group, value) = unsafe { group_ref(groups, at) };
    // SAFETY: probe membership retains a nonempty inflight chain in these tables.
    let head = unsafe { value.nodes.inflight.front_key() };
    let node = unsafe { node_ref(nodes, head) }.0;
    Some(Position { group, node })
}

fn unlink_probe(group: &GroupEntry<'_>, nodes: &Nodes, queues: &mut journal::Queues) {
    let key = *group.key();
    let at = compact::raw::index(group);
    let hook = &compact::raw::read(group).probe;
    if hook.is_linked(at.get()) {
        if queues
            .probe
            .cursor
            .is_some_and(|position| position.group == key)
        {
            queues.probe.cursor = next_group(group.source(), nodes, hook.next_index());
        }
        unsafe {
            depot::raw::Hooks::<1>::chain_unlink(&**group.source(), &queues.probe.chain, at).idle();
        }
    }
}

fn advance_probe(node: &NodeEntry<'_>, group: &GroupEntry<'_>, queues: &mut journal::Queues) {
    let position = Position {
        group: *group.key(),
        node: *node.key(),
    };
    if queues.probe.cursor == Some(position) {
        queues.probe.cursor = match compact::raw::read(node).delivery.next_index() {
            Some(at) => Some(Position {
                group: position.group,
                node: unsafe { node_ref(node.source(), at) }.0,
            }),
            None => next_group(
                group.source(),
                node.source(),
                compact::raw::read(group).probe.next_index(),
            ),
        };
    }
}

pub(super) fn untrack(
    node: &mut NodeEntry<'_>,
    group: &mut GroupEntry<'_>,
    queues: &mut journal::Queues,
) {
    let carriers = compact::raw::read(node).carriers;
    if carriers != 0 {
        advance_probe(node, group, queues);
    }
    let queue = if carriers == 0 {
        &compact::raw::read(group).nodes.retry
    } else {
        &compact::raw::read(group).nodes.inflight
    };
    let at = compact::raw::index(node);
    if compact::raw::read(node).delivery.is_linked(at.get()) {
        unsafe { depot::raw::Hooks::<1>::chain_unlink(&**node.source(), queue, at).idle() };
        if carriers == 0 && compact::raw::read(group).active {
            let wire_len = compact::raw::read(node).wire_len.get();
            for ledger in [&mut queues.work, &mut compact::raw::write(group).retry_work] {
                ledger.remove(1, u32::from(wire_len));
            }
        }
    }
    if compact::raw::read(group).nodes.retry.is_empty() {
        unlink_group::<0>(group, &queues.retry);
    }
    if compact::raw::read(group).nodes.inflight.is_empty() {
        unlink_probe(group, node.source(), queues);
    }
    compact::raw::write(node).carriers = 0;
}

pub(super) fn cancel(mut group: GroupEntry<'_>, nodes: &Nodes, queues: &mut journal::Queues) {
    let value = compact::raw::read(&group);
    let len = value.len;
    queues
        .work
        .remove(value.retry_work.frames, value.retry_work.wire_bytes);
    unlink_group::<0>(&group, &queues.retry);
    unlink_probe(&group, nodes, queues);
    queues.ledger.active -= len;
    if len == 0 {
        compact::raw::discard(group);
    } else {
        let value = compact::raw::write(&mut group);
        value.active = false;
        value.retry_work = RetryLedger::default();
        unsafe {
            depot::raw::Hooks::<2>::chain_push(
                &**group.source(),
                &queues.reclaim,
                compact::raw::index(&group),
            );
        }
    }
}

pub(super) fn remove_node<'a, const ACTIVE: bool>(
    mut node: NodeEntry<'a>,
    group: &mut GroupEntry<'_>,
    queues: &mut journal::Queues,
) {
    untrack(&mut node, group, queues);
    compact::raw::write(group).len -= 1;
    if ACTIVE {
        queues.ledger.active -= 1;
    }
    unsafe {
        depot::raw::Hooks::<0>::chain_unlink(
            &**node.source(),
            &compact::raw::read(group).nodes.all,
            compact::raw::index(&node),
        );
    }
    compact::raw::discard(node);
}

pub(super) fn retire_group(group: GroupEntry<'_>, queues: &journal::Queues) {
    if compact::raw::read(&group).len == 0 {
        unlink_group::<2>(&group, &queues.reclaim);
        compact::raw::discard(group);
    }
}

pub(super) fn transfer<const RESEND: bool>(
    node: &mut NodeEntry<'_>,
    group: &mut GroupEntry<'_>,
    queues: &mut journal::Queues,
) {
    if !RESEND {
        advance_probe(node, group, queues);
    }
    let value = compact::raw::read(group);
    let (source, target) = if RESEND {
        (&value.nodes.retry, &value.nodes.inflight)
    } else {
        (&value.nodes.inflight, &value.nodes.retry)
    };
    let hooks = &**node.source();
    unsafe {
        let detached =
            depot::raw::Hooks::<1>::chain_unlink(hooks, source, compact::raw::index(node));
        depot::raw::Hooks::<1>::push(hooks, detached, target);
    }
    if RESEND {
        if compact::raw::read(group).nodes.retry.is_empty() {
            unlink_group::<0>(group, &queues.retry);
        }
        let at = compact::raw::index(group);
        if !compact::raw::read(group).probe.is_linked(at.get()) {
            unsafe {
                depot::raw::Hooks::<1>::chain_push(&**group.source(), &queues.probe.chain, at)
            };
        }
        compact::raw::write(node).carriers = 1;
    } else {
        if compact::raw::read(group).nodes.inflight.is_empty() {
            unlink_probe(group, node.source(), queues);
        }
        let at = compact::raw::index(group);
        if !compact::raw::read(group).retry.is_linked(at.get()) {
            unsafe { depot::raw::Hooks::<0>::chain_push(&**group.source(), &queues.retry, at) };
        }
        compact::raw::write(node).carriers = 0;
    }
    let wire_len = compact::raw::read(node).wire_len.get();
    for ledger in [&mut queues.work, &mut compact::raw::write(group).retry_work] {
        if RESEND {
            ledger.remove(1, u32::from(wire_len));
        } else {
            ledger.frames += 1;
            ledger.wire_bytes += u32::from(wire_len);
            ledger.wire_ceiling = ledger.wire_ceiling.max(wire_len);
        }
    }
}

/// # Safety
/// The supplied head remains first in this journal's nonempty reclaim queue.
pub(super) unsafe fn reclaim<const WHOLE: bool>(
    journal: &mut journal::Journal,
    head: links::Index,
) {
    let mut group: GroupEntry<'_> = unsafe { compact::raw::project(&mut journal.groups, head) };
    loop {
        let at = unsafe { compact::raw::read(&group).nodes.all.front_key() };
        let node: NodeEntry<'_> = unsafe { compact::raw::project(&mut journal.nodes, at) };
        remove_node::<false>(node, &mut group, &mut journal.queues);
        if compact::raw::read(&group).len == 0 {
            unsafe {
                depot::raw::Hooks::<2>::chain_pop(&**group.source(), &journal.queues.reclaim, head)
            };
            compact::raw::discard(group);
            return;
        }
        if !WHOLE {
            return;
        }
    }
}

/// # Safety
/// The same emission retains each selected node and its active original group.
pub(super) unsafe fn resend(journal: &mut journal::Journal, retry: super::Retry) {
    let mut node: NodeEntry<'_> = unsafe { depot::raw::Proof::new((&mut journal.nodes, retry.0)) };
    let parent = compact::raw::read(&node).group;
    let mut group: GroupEntry<'_> =
        unsafe { depot::raw::Proof::new((&mut journal.groups, parent)) };
    transfer::<true>(&mut node, &mut group, &mut journal.queues);
}

/// # Safety
/// The selected node, carrier count and original group remain admitted.
pub(super) unsafe fn probe(journal: &mut journal::Journal, probe: super::Probe) {
    let mut node: NodeEntry<'_> =
        unsafe { depot::raw::Proof::new((&mut journal.nodes, probe.key)) };
    let parent = compact::raw::read(&node).group;
    let group: GroupEntry<'_> = unsafe { depot::raw::Proof::new((&mut journal.groups, parent)) };
    advance_probe(&node, &group, &mut journal.queues);
    compact::raw::write(&mut node).carriers = probe.carriers.get();
}

/// # Safety
/// Selection retains this active node; only its original stream owner retired.
pub(super) unsafe fn cancel_selected(
    journal: &mut journal::Journal,
    selected: key::Handle<NodeTag>,
) {
    let node: NodeEntry<'_> = unsafe { depot::raw::Proof::new((&mut journal.nodes, selected)) };
    let parent = compact::raw::read(&node).group;
    let group: GroupEntry<'_> = unsafe { depot::raw::Proof::new((&mut journal.groups, parent)) };
    cancel(group, node.source(), &mut journal.queues);
}

/// # Safety
/// The emission retains admitted selections, totals and capacities through seal.
/// Partial fresh selections also retain their active link.
pub(in crate::conn) unsafe fn commit_streams<const N: usize>(
    state: &mut transmit::State<'_>,
    entries: &mut array::Vec<journal::Entry, N>,
    fresh: &[[u8; 4]],
    pending: usize,
    sent: u64,
    pools: &mut pools::Pools,
    packet: &mut journals::Packet,
) {
    if !fresh.is_empty() {
        state.map.data.schedule.consumed = true;
    }
    for entry in entries.drain() {
        let handle = match entry {
            journal::Entry::Retry(selected) => {
                unsafe { resend(&mut state.deliveries, selected) };
                selected.0
            }
            journal::Entry::Probe(selected) => {
                unsafe { probe(&mut state.deliveries, selected) };
                selected.key
            }
        };
        unsafe { pools::raw::push_stream(pools, packet, handle) };
    }
    for &[window, flags, low, high] in fresh {
        // SAFETY: the sealed packet retains this index in its unchanged scheduler window.
        let owner = unsafe { *state.scratch_pending.get_unchecked(usize::from(window)) };
        // SAFETY: the frozen emission retains this exact occupied generation through seal.
        let mut slot = unsafe { depot::raw::Project::project(&mut state.map.core, owner.0) };
        let entry = slot.get_mut();
        let extent = entry.pending;
        let bytes = u16::from_le_bytes([low, high]);
        let whole = flags & FRAME_WHOLE != 0;
        let (prefix, pending) = if whole {
            (extent, varint::Span::empty(extent.end()))
        } else {
            // SAFETY: the sealed row carries the prefix encoded from this unchanged span.
            unsafe { varint::raw::split(extent, u64::from(bytes)) }
        };
        let fin = flags & FRAME_FIN != 0;
        let boundary = if fin { Boundary::End } else { Boundary::More };
        let range = Range::new(prefix, boundary);
        let header = u16::from(flags & FRAME_HEADER);
        let wire_len = NonZero::<u16>::MIN.saturating_add(bytes + (header - 1));
        let journal::Journal {
            nodes,
            groups,
            queues,
            ..
        } = &mut state.deliveries;
        let mut group: GroupEntry<'_> = match entry.delivery_group {
            Some(id)
                if matches!(
                    groups.get(id.index(), id.generation()),
                    Some((_, group)) if group.active && group.owner == owner
                ) =>
            unsafe { depot::raw::Proof::new((groups, id)) },
            _ => {
                let group: GroupEntry<'_> = unsafe { compact::raw::insert(groups, owner) };
                entry.delivery_group = Some(*group.key());
                group
            }
        };
        let node: NodeEntry<'_> =
            unsafe { compact::raw::insert(nodes, (*group.key(), range, wire_len)) };
        queues.ledger.active += 1;
        let key = *node.key();
        if compact::raw::read(&group).nodes.inflight.is_empty() {
            unsafe {
                depot::raw::Hooks::<1>::chain_push(
                    &**group.source(),
                    &queues.probe.chain,
                    compact::raw::index(&group),
                );
            }
        }
        unsafe {
            depot::raw::Hooks::<0>::chain_push(
                &**node.source(),
                &compact::raw::read(&group).nodes.all,
                compact::raw::index(&node),
            );
            depot::raw::Hooks::<1>::chain_push(
                &**node.source(),
                &compact::raw::read(&group).nodes.inflight,
                compact::raw::index(&node),
            );
        }
        compact::raw::write(&mut group).len += 1;
        entry.pending = pending;
        if fin {
            entry.phase = queue::Phase::Sent;
        }
        if whole {
            slot.set_active(false);
        }
        unsafe { pools::raw::push_stream(pools, packet, key) };
    }
    state.map.data.pending = pending;
    state.peer.total_sent = sent;
}

const _: () = {
    assert!(std::mem::size_of::<Nodes>() <= 32);
    assert!(std::mem::size_of::<Groups>() == std::mem::size_of::<Nodes>());
};

pub(super) fn active_group(
    groups: &mut Groups,
    key: key::Handle<GroupTag>,
) -> Option<GroupEntry<'_>> {
    if !groups.get(key.index(), key.generation())?.1.active {
        return None;
    }
    // SAFETY: the live generation and its active state were checked under this loan.
    Some(unsafe { depot::raw::Proof::new((groups, key)) })
}

pub(super) fn try_grow(journal: &mut journal::Journal, upper: usize) -> Result<(), Reason> {
    if !journal.has_room(upper) {
        return Err(Reason::Full);
    }
    while journal.groups.available().get() < upper {
        let Some(head) = journal.queues.reclaim.first() else {
            return Err(Reason::Full);
        };
        unsafe { reclaim::<true>(journal, head) };
    }
    while journal.nodes.available().get() < upper {
        let Some(head) = journal.queues.reclaim.first() else {
            return Err(Reason::Full);
        };
        unsafe { reclaim::<false>(journal, head) };
    }
    let count = Count::new(upper as u32);
    let limit = Count::new(u32::from(journal.queues.ledger.limit));
    let groups = unsafe { journal.groups.try_grow(count, limit) }?;
    let nodes = unsafe { journal.nodes.try_grow(count, limit) }?;
    if let Some(spare) = groups {
        unsafe { journal.groups.replace(spare) };
    }
    if let Some(spare) = nodes {
        unsafe { journal.nodes.replace(spare) };
    }
    Ok(())
}
