use crate::conn::Selected;
use crate::conn::stream::state::transmit::log::{
    Group, GroupTag, Node, NodeTag, Position, RetryLedger, journal,
};
use crate::conn::{
    machine::storage::{self, compact},
    output::{
        delivery,
        journals::{self, pools},
    },
    stream::state::transmit::{self, queue},
};
use o3::depot::arena::slab::key;
use o3::depot::{self, array, index::Initialized, queue::links};

type NodeEntry<'a> = Selected<&'a mut Nodes, storage::Key<NodeTag>, ()>;
type GroupEntry<'a> = Selected<&'a mut Groups, storage::Key<GroupTag>, ()>;
type Nodes = compact::raw::Core<Node, key::Generation<{ u32::MAX }>>;
type Groups = compact::raw::Core<Group, key::Generation<{ u32::MAX }>>;

/// # Safety
/// The index remains initialized in this unchanged node store.
pub(super) unsafe fn node_ref(nodes: &Nodes, at: links::Index) -> (storage::Key<NodeTag>, &Node) {
    let (epoch, value) = compact::raw::Core::project(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((nodes, at))
    });
    (
        storage::Key::from_parts(key::Parts::new(at.raw(), epoch)),
        value,
    )
}

unsafe fn group_ref(groups: &Groups, at: links::Index) -> (storage::Key<GroupTag>, &Group) {
    let (epoch, value) = compact::raw::Core::project(unsafe {
        depot::raw::Proof::<_, Initialized<()>>::new((groups, at))
    });
    (
        storage::Key::from_parts(key::Parts::new(at.raw(), epoch)),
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

pub(super) fn index<Tag>(key: storage::Key<Tag>) -> links::Index {
    // SAFETY: every live key was admitted below the compact endpoint sentinel.
    unsafe { depot::raw::Word::from_offset(key.index() as usize) }
}

unsafe fn group_at<'a>(core: &'a mut Groups, at: links::Index) -> GroupEntry<'a> {
    unsafe { compact::raw::project(core, at) }
}

/// # Safety
/// The index remains initialized in this exclusively borrowed node store.
pub(super) unsafe fn node_at<'a>(core: &'a mut Nodes, at: links::Index) -> NodeEntry<'a> {
    unsafe { compact::raw::project(core, at) }
}

fn unlink_group<const PLANE: usize>(group: &GroupEntry<'_>, queue: &links::raw::Chain) {
    let at = index(*group.key());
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
    let at = index(key);
    let hook = &compact::raw::read(&group).probe;
    if hook.is_linked(at.get()) {
        if queues
            .probe
            .cursor
            .is_some_and(|position| position.group == key)
        {
            queues.probe.cursor = next_group(&**group.source(), nodes, hook.next_index());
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
        queues.probe.cursor = match compact::raw::read(&node).delivery.next_index() {
            Some(at) => Some(Position {
                group: position.group,
                node: unsafe { node_ref(&**node.source(), at) }.0,
            }),
            None => next_group(
                &**group.source(),
                &**node.source(),
                compact::raw::read(&group).probe.next_index(),
            ),
        };
    }
}

pub(super) fn untrack(
    node: &mut NodeEntry<'_>,
    group: &mut GroupEntry<'_>,
    queues: &mut journal::Queues,
    work: &mut RetryLedger,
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
    let at = index(*node.key());
    if compact::raw::read(node).delivery.is_linked(at.get()) {
        unsafe { depot::raw::Hooks::<1>::chain_unlink(&**node.source(), queue, at).idle() };
        if carriers == 0 && compact::raw::read(group).active {
            let wire_len = compact::raw::read(node).wire_len.get();
            for ledger in [&mut *work, &mut compact::raw::write(group).retry_work] {
                ledger.frames -= 1;
                ledger.wire_bytes -= u32::from(wire_len);
                if ledger.frames == 0 {
                    ledger.wire_ceiling = 0;
                }
            }
        }
    }
    if compact::raw::read(group).nodes.retry.is_empty() {
        unlink_group::<0>(group, &queues.retry);
    }
    if compact::raw::read(group).nodes.inflight.is_empty() {
        unlink_probe(group, &**node.source(), queues);
    }
    compact::raw::write(node).carriers = 0;
}

pub(super) fn cancel(
    mut group: GroupEntry<'_>,
    nodes: &Nodes,
    queues: &mut journal::Queues,
    ledger: &mut journal::Ledger,
    work: &mut RetryLedger,
) {
    let value = compact::raw::read(&group);
    let len = value.len;
    work.frames -= value.retry_work.frames;
    work.wire_bytes -= value.retry_work.wire_bytes;
    if work.frames == 0 {
        work.wire_ceiling = 0;
    }
    unlink_group::<0>(&group, &queues.retry);
    unlink_probe(&group, nodes, queues);
    ledger.active -= len;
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
                index(*group.key()),
            );
        }
    }
}

pub(super) fn remove_node<'a, const ACTIVE: bool>(
    mut node: NodeEntry<'a>,
    group: &mut GroupEntry<'_>,
    queues: &mut journal::Queues,
    ledger: &mut journal::Ledger,
    work: &mut RetryLedger,
) {
    untrack(&mut node, group, queues, work);
    compact::raw::write(group).len -= 1;
    if ACTIVE {
        ledger.active -= 1;
    }
    unsafe {
        depot::raw::Hooks::<0>::chain_unlink(
            &**node.source(),
            &compact::raw::read(group).nodes.all,
            index(*node.key()),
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
    work: &mut RetryLedger,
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
        let detached = depot::raw::Hooks::<1>::chain_unlink(hooks, source, index(*node.key()));
        depot::raw::Hooks::<1>::push(hooks, detached, target);
    }
    if RESEND {
        if compact::raw::read(group).nodes.retry.is_empty() {
            unlink_group::<0>(group, &queues.retry);
        }
        let at = index(*group.key());
        if !compact::raw::read(group).probe.is_linked(at.get()) {
            unsafe {
                depot::raw::Hooks::<1>::chain_push(&**group.source(), &queues.probe.chain, at)
            };
        }
        compact::raw::write(node).carriers = 1;
    } else {
        if compact::raw::read(group).nodes.inflight.is_empty() {
            unlink_probe(group, &**node.source(), queues);
        }
        let at = index(*group.key());
        if !compact::raw::read(group).retry.is_linked(at.get()) {
            unsafe { depot::raw::Hooks::<0>::chain_push(&**group.source(), &queues.retry, at) };
        }
        compact::raw::write(node).carriers = 0;
    }
    let wire_len = compact::raw::read(node).wire_len.get();
    for ledger in [&mut *work, &mut compact::raw::write(group).retry_work] {
        if RESEND {
            ledger.frames -= 1;
            ledger.wire_bytes -= u32::from(wire_len);
            if ledger.frames == 0 {
                ledger.wire_ceiling = 0;
            }
        } else {
            ledger.frames += 1;
            ledger.wire_bytes += u32::from(wire_len);
            ledger.wire_ceiling = ledger.wire_ceiling.max(wire_len);
        }
    }
}

pub(super) struct Scan<'a, const PROBE: bool> {
    journal: &'a journal::Journal,
    group: links::Index,
    node: links::Index,
}

impl<'a, const PROBE: bool> Scan<'a, PROBE> {
    pub(super) fn first(journal: &'a journal::Journal) -> Option<Self> {
        let group = (if PROBE {
            &journal.queues.probe.chain
        } else {
            &journal.queues.retry
        })
        .first()?;
        Some(unsafe { Self::head(journal, group) })
    }

    pub(super) fn bind(journal: &'a journal::Journal, position: Position) -> Option<Self> {
        let group = journal
            .groups
            .get(position.group.index(), position.group.generation())?;
        let group_at = index(position.group);
        if !(if PROBE { &group.probe } else { &group.retry }).is_linked(group_at.get()) {
            return None;
        }
        let node = journal
            .nodes
            .get(position.node.index(), position.node.generation())?;
        let node_at = index(position.node);
        if !node.delivery.is_linked(node_at.get()) || node.group != position.group {
            return None;
        }
        Some(Self {
            journal,
            group: group_at,
            node: node_at,
        })
    }

    unsafe fn head(journal: &'a journal::Journal, group: links::Index) -> Self {
        let state = unsafe { group_ref(&journal.groups, group) }.1;
        let node = unsafe {
            (if PROBE {
                &state.nodes.inflight
            } else {
                &state.nodes.retry
            })
            .front_key()
        };
        Self {
            journal,
            group,
            node,
        }
    }

    pub(super) fn get(&self) -> (Position, &'a Group, &'a Node) {
        let (group, parent) = unsafe { group_ref(&self.journal.groups, self.group) };
        let (node, value) = unsafe { node_ref(&self.journal.nodes, self.node) };
        (Position { group, node }, parent, value)
    }

    pub(super) fn next(mut self) -> Option<Self> {
        let (_, group, node) = self.get();
        if let Some(next) = node.delivery.next_index() {
            self.node = next;
            Some(self)
        } else {
            let group = (if PROBE { &group.probe } else { &group.retry }).next_index()?;
            Some(unsafe { Self::head(self.journal, group) })
        }
    }
}

const _: () = {
    assert!(std::mem::size_of::<Scan<'static, false>>() <= 48);
    assert!(
        std::mem::size_of::<Option<Scan<'static, false>>>()
            == std::mem::size_of::<Scan<'static, false>>()
    );
    assert!(
        std::mem::size_of::<Scan<'static, true>>() == std::mem::size_of::<Scan<'static, false>>()
    );
};

/// # Safety
/// The supplied head remains first in this journal's nonempty reclaim queue.
pub(super) unsafe fn reclaim<const WHOLE: bool>(
    journal: &mut journal::Journal,
    head: links::Index,
) {
    let mut group = unsafe { group_at(&mut journal.groups, head) };
    loop {
        let at = unsafe { compact::raw::read(&group).nodes.all.front_key() };
        let node = unsafe { node_at(&mut journal.nodes, at) };
        remove_node::<false>(
            node,
            &mut group,
            &mut journal.queues,
            &mut journal.ledger,
            &mut journal.retry_work,
        );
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
    transfer::<true>(
        &mut node,
        &mut group,
        &mut journal.queues,
        &mut journal.retry_work,
    );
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
    selected: delivery::StreamKey,
) {
    let node: NodeEntry<'_> = unsafe { depot::raw::Proof::new((&mut journal.nodes, selected)) };
    let parent = compact::raw::read(&node).group;
    let group: GroupEntry<'_> = unsafe { depot::raw::Proof::new((&mut journal.groups, parent)) };
    cancel(
        group,
        &**node.source(),
        &mut journal.queues,
        &mut journal.ledger,
        &mut journal.retry_work,
    );
}

/// # Safety
/// This unchanged emission retains the selections, scalar totals and capacities
/// admitted by journal::reserve and the packet pools.
pub(in crate::conn) unsafe fn commit_streams<const N: usize>(
    state: &mut transmit::State<'_>,
    entries: &mut array::Vec<journal::Entry, N>,
    pending: usize,
    sent: u64,
    pools: &mut journals::Pools,
    packet: &mut journals::Packet,
) {
    if matches!(
        entries.as_slice().last(),
        Some(journal::Entry::Fresh { .. })
    ) {
        state.scratch_consumed = true;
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
            journal::Entry::Fresh { owner, written } => {
                let live = unsafe {
                    depot::raw::Proof::<_, Initialized<journal::Insert>>::new((
                        &mut state.map,
                        owner,
                    ))
                };
                let mut sender: queue::Occupied<'_, '_, journal::Insert> = live.into();
                let (send, owner) = sender.delivery_group();
                let journal::Journal {
                    nodes,
                    groups,
                    queues,
                    ledger,
                    ..
                } = &mut state.deliveries;
                let mut group: GroupEntry<'_> = match *owner {
                    Some(id)
                        if matches!(
                            groups.get(id.index(), id.generation()),
                            Some(group) if group.active && group.owner == send
                        ) =>
                    unsafe { depot::raw::Proof::new((groups, id)) },
                    _ => {
                        let group: GroupEntry<'_> = unsafe { compact::raw::insert(groups, send) };
                        *owner = Some(*group.key());
                        group
                    }
                };
                let node: NodeEntry<'_> =
                    unsafe { compact::raw::insert(nodes, (*group.key(), &written)) };
                ledger.active += 1;
                let key = *node.key();
                if compact::raw::read(&group).nodes.inflight.is_empty() {
                    unsafe {
                        depot::raw::Hooks::<1>::chain_push(
                            &**group.source(),
                            &queues.probe.chain,
                            index(*group.key()),
                        );
                    }
                }
                unsafe {
                    depot::raw::Hooks::<0>::chain_push(
                        &**node.source(),
                        &compact::raw::read(&group).nodes.all,
                        index(key),
                    );
                    depot::raw::Hooks::<1>::chain_push(
                        &**node.source(),
                        &compact::raw::read(&group).nodes.inflight,
                        index(key),
                    );
                }
                compact::raw::write(&mut group).len += 1;
                sender.publish(written);
                key
            }
        };
        unsafe { pools::raw::push_stream(pools, packet, handle) };
    }
    state.map.data.pending = pending;
    state.peer.total_sent = sent;
}

const _: () = {
    assert!(std::mem::size_of::<Nodes>() <= 32);
    assert!(std::mem::size_of::<Groups>() == std::mem::size_of::<Nodes>());
};
