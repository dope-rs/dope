use crate::conn::output::control;
use crate::conn::stream::state::resident::sides;
use crate::conn::stream::state::transmit::log::NodeTag;
use crate::conn::stream::{
    event::queue,
    state::transmit::{
        log,
        queue::{Phase, recycle::Recycle},
    },
};
use crate::conn::{self, machine::storage::compact, stream::state::State};
use crate::stream::{
    Recv,
    release::{self, Batch, Observer},
    send::{self, admit},
};
use crate::wire::stream::Id;
use log::journal::Journal;
use o3::depot::arena::slab::key;
use o3::depot::{self, queue::pool};
use std::num::NonZero;

pub(in crate::conn) fn acknowledge<
    'd,
    B: Recv,
    J: Copy,
    M: release::Mode,
    E: release::Sink<J, Mode = M>,
    const TRACKED: usize,
>(
    state: &mut State<'d, B>,
    events: &mut queue::Pending,
    effects: &mut conn::Effects<TRACKED>,
    handle: key::Handle<NodeTag>,
    ctrl: &mut control::State,
    evidence: &mut E,
    identity: J,
) {
    let State {
        resident: registry,
        transmit,
        ..
    } = state;
    let Journal {
        nodes,
        groups,
        queues,
        ledger,
        retry_work: retry,
    } = &mut transmit.deliveries;
    let Some(value) = nodes.get(handle.index(), handle.generation()) else {
        return;
    };
    let parent = value.group;
    let mut node = unsafe { depot::raw::Proof::new((&mut *nodes, handle)) };
    let mut group = unsafe { depot::raw::Proof::new((groups, parent)) };
    if compact::raw::read(&node).is_acked(*node.key()) {
        return;
    }
    if !compact::raw::read(&group).active {
        log::raw::remove_node::<false>(node, &mut group, queues, ledger, retry);
        log::raw::retire_group(group, queues);
        return;
    }
    let first = unsafe { compact::raw::read(&group).nodes.all.front_key() };
    if first != log::raw::index(*node.key()) {
        let (key, head) = unsafe { log::raw::node_ref(&**node.source(), first) };
        if !head.is_acked(key) {
            log::raw::untrack(&mut node, &mut group, queues, retry);
        }
        return;
    }
    let Some(mut sender) = transmit.map.occupied(compact::raw::read(&group).owner) else {
        log::raw::cancel(group, &**node.source(), queues, ledger, retry);
        return;
    };
    let id = sender.id();
    let mut bytes = 0;
    let mut last;
    loop {
        last = compact::raw::read(&node).range;
        bytes += last.len_usize();
        let next = compact::raw::read(&node).all.next_index();
        log::raw::remove_node::<true>(node, &mut group, queues, ledger, retry);
        match next {
            Some(at) => {
                node = unsafe { log::raw::node_at(&mut *nodes, at) };
                if !compact::raw::read(&node).is_acked(*node.key()) {
                    break;
                }
            }
            None => break,
        }
    }
    log::raw::retire_group(group, queues);
    let closed = {
        let (_, entry, mut chunks, _, budget, buffers) = sender.split();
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
            && let Some(removed) = NonZero::new(start.saturating_sub(entry.cursor.start) as usize)
        {
            match pool::View::from(&chunks).iter().next_entry() {
                Some((index, send::Buffer::Retained(_))) if entry.cursor.index == Some(index) => {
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
    if !closed {
        return;
    }
    let Some((key, _)) = registry.find::<true>(id) else {
        return;
    };
    let slot = sender.entry.handle().index();
    if sides::State::<true>::new(registry)
        .remove(key, id, slot)
        .is_none()
    {
        return;
    }
    sender
        .entry
        .retire(Recycle::new(ctrl, &mut transmit.deliveries));
    state.retire_send(events, id, ctrl);
}

pub(in crate::conn) fn retire_reset<'d, B: Recv, J: Copy, E: release::Sink<J>>(
    state: &mut State<'d, B>,
    events: &mut queue::Pending,
    id: Id,
    ctrl: &mut control::State,
    evidence: &mut E,
    identity: J,
) -> Result<(), conn::Error> {
    let State {
        resident: registry,
        transmit,
        ..
    } = state;
    let Some((key, sender)) = transmit.map.bind(id, registry) else {
        return Ok(());
    };
    if !sender.state().is_reset() {
        return Err(crate::conn::Error::Internal);
    }
    let slot = sender.entry.handle().index();
    if sides::State::<true>::new(registry)
        .remove(key, id, slot)
        .is_none()
    {
        return Ok(());
    }
    sender
        .entry
        .retire(Recycle::new(ctrl, &mut transmit.deliveries));
    state.retire_send(events, id, ctrl);
    if let Some(observer) = evidence.receipts() {
        observer.release(
            identity,
            Default::default(),
            admit::Source::new(id),
            release::Cause::ResetAcked,
        );
    }
    Ok(())
}
