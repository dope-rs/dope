use crate::conn::stream::state::transmit::{
    self,
    log::{self, NodeTag, journal},
    queue::{Map, Occupied, Phase},
};
use crate::conn::{self, machine::storage::compact, stream::event};
use crate::stream::{
    Batch, outbound,
    release::{self, Observer},
    send::{self, admit},
};
use event::queue;
use o3::depot::{self, arena::slab::key, queue::pool};
use std::{num::NonZero, ops::ControlFlow};

pub(in crate::conn::stream::state::transmit::log) struct Pending<'a> {
    node: log::raw::NodeEntry<'a>,
    group: log::raw::GroupEntry<'a>,
    queues: &'a mut journal::Queues,
}

impl<'a> Pending<'a> {
    pub(in crate::conn::stream::state::transmit::log) fn take(
        journal: &'a mut journal::Journal,
        handle: key::Handle<NodeTag>,
    ) -> Option<Self> {
        let journal::Journal {
            nodes,
            groups,
            queues,
        } = journal;
        let (_, value) = nodes.get(handle.index(), handle.generation())?;
        if value.is_acked(handle) {
            return None;
        }
        let parent = value.group;
        // SAFETY: the matching live node retains its parent until removal under this exclusive journal.
        let node = unsafe { depot::raw::Proof::new((nodes, handle)) };
        let mut group = unsafe { depot::raw::Proof::new((groups, parent)) };
        if compact::raw::read(&group).active {
            return Some(Self {
                node,
                group,
                queues,
            });
        }
        log::raw::remove_node::<false>(node, &mut group, queues);
        log::raw::retire_group(group, queues);
        None
    }

    fn mark_hole(&mut self) -> ControlFlow<()> {
        let Self {
            node,
            group,
            queues,
        } = self;
        // SAFETY: the acknowledged node belongs to this group's nonempty all chain.
        let first = unsafe { compact::raw::read(group).nodes.all.front_key() };
        if first == compact::raw::index(node) {
            return ControlFlow::Continue(());
        }
        let (key, head) = unsafe { log::raw::node_ref(node.source(), first) };
        if !head.is_acked(key) {
            log::raw::untrack(node, group, queues);
        }
        ControlFlow::Break(())
    }

    fn retire(self) -> (usize, outbound::Range) {
        let Self {
            node,
            mut group,
            queues,
        } = self;
        let (nodes, mut key) = node.into_inner();
        let mut bytes = 0;
        let last = loop {
            // SAFETY: the first node is the admitted head, and each successor remains
            // initialized under the same journal loan after its predecessor is removed.
            let node = unsafe { depot::raw::Proof::new((&mut *nodes, key)) };
            let value = compact::raw::read(&node);
            let range = value.range;
            let next = value.all.next_index();
            bytes += range.len_usize();
            log::raw::remove_node::<true>(node, &mut group, queues);
            let Some(at) = next else { break range };
            let (next, value) = unsafe { log::raw::node_ref(nodes, at) };
            if !value.is_acked(next) {
                break range;
            }
            key = next;
        };
        log::raw::retire_group(group, queues);
        (bytes, last)
    }

    pub(in crate::conn::stream::state::transmit::log) fn acknowledge<
        's,
        'd,
        J: Copy,
        M: release::Mode,
        const TRACKED: usize,
    >(
        mut self,
        map: &'s mut Map<'d>,
        events: &mut queue::Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut impl release::Sink<J, Mode = M>,
        identity: J,
    ) -> Option<Occupied<'s, 'd>> {
        if self.mark_hole().is_break() {
            return None;
        }
        let Some(mut sender) = map.occupied(compact::raw::read(&self.group).owner) else {
            log::raw::cancel(self.group, self.node.source(), self.queues);
            return None;
        };
        let id = sender.id();
        let (bytes, last) = self.retire();
        let closed = {
            let (entry, mut chunks, _, budget, buffers) =
                transmit::raw::parts(&mut sender.entry, sender.data);
            let mut released = Batch::<M>::wire_bytes(bytes);
            {
                let mut lane = chunks.borrow_mut();
                let mut rest = NonZero::new(bytes);
                while let Some(left) = rest {
                    // SAFETY: the acknowledged prefix belongs to this exact
                    // exclusively borrowed lane and is still fully retained.
                    let (mut front, (offset, left)) = unsafe {
                        depot::raw::Project::<(), pool::Head>::project(
                            (lane, (&mut entry.front, left)),
                            (),
                        )
                    };
                    let free = front.get_mut().len() - *offset;
                    if left.get() < free {
                        *offset += left.get();
                        if let send::Buffer::Retained(source) = front.get_mut() {
                            let (resident, segments) =
                                unsafe { M::pop(source, offset, &mut released.proof) };
                            released.budget.resident_bytes += resident;
                            released.budget.segments += segments;
                        }
                        break;
                    }
                    rest = NonZero::new(left.get() - free);
                    *offset = 0;
                    lane = released.release(front, buffers);
                }
            }
            let buffered = entry.buffered_len() - bytes;
            entry.base_offset = last.end_offset();
            if matches!(last.boundary(), send::Boundary::End) {
                entry.phase = Phase::Acked;
            }
            let start = entry.head_offset();
            if entry.cursor.index.is_some()
                && let Some(removed) =
                    NonZero::new(start.saturating_sub(entry.cursor.start) as usize)
            {
                match pool::View::from(&chunks).iter().next_entry() {
                    Some((index, send::Buffer::Retained(_)))
                        if entry.cursor.index == Some(index) =>
                    {
                        // SAFETY: this uninterrupted lane loan removed only a
                        // prefix of the same live head's retained chain suffix.
                        unsafe {
                            entry.cursor.segments.rebase(removed);
                        }
                        entry.cursor.start = start;
                    }
                    _ => entry.cursor.clear(),
                }
            }
            let closed = matches!(entry.phase(), Phase::Acked) && buffered == 0;
            if closed {
                entry.delivery_group = None;
            }
            budget.release(released.budget, events, effects);
            if let Some(observer) = evidence.receipts() {
                observer.release(
                    identity,
                    released.proof,
                    admit::Source::new(id),
                    release::Cause::Acked,
                );
            }
            closed
        };
        closed.then_some(sender)
    }

    pub(in crate::conn::stream::state::transmit::log) fn lose(mut self) {
        let value = compact::raw::read(&self.node);
        if value.carriers == 0
            || !value
                .delivery
                .is_linked(compact::raw::index(&self.node).get())
        {
            return;
        }
        if value.carriers > 1 {
            compact::raw::write(&mut self.node).carriers -= 1;
        } else {
            log::raw::transfer::<false>(&mut self.node, &mut self.group, self.queues);
        }
    }
}
