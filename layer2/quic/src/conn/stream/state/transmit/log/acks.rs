use std::num::NonZero;

use o3::depot::{self, queue::pool};

use crate::conn::output::{control, delivery};
use crate::conn::stream::state::transmit::{log, queue};
use crate::conn::stream::{event::queue::Pending, state::resident::Table};
use crate::stream::{
    outbound::{self, chunk},
    release::{self, batch},
    send::{self, admit},
};
use crate::wire::stream::Id;
use log::{
    journal,
    links::{storage::Account, topology::Record},
};
use queue::recycle::Recycle;

impl<'d> queue::Map<'d> {
    pub(in crate::conn::stream) fn acknowledge<E: release::Sink>(
        &mut self,
        deliveries: &mut journal::Journal,
        handle: delivery::StreamKey,
        registry: &mut Table,
        control: &mut control::Pending,
        events: &mut Pending,
        evidence: &mut E,
    ) -> Option<Id> {
        let record = Record::acknowledge(deliveries, handle)?;
        let Some(mut sender) = self.occupied(record.group.get().owner) else {
            record.cancel();
            return None;
        };
        let id = sender.id();
        let mut last = record.node.get().range;
        let mut bytes = last.len_usize();
        let mut next = record.next(Account::Active);
        while let Some(record) = next {
            let key = record.node.key();
            let node = record.node.get();
            if !node.is_acked(key) {
                break;
            }
            last = node.range;
            bytes += last.len_usize();
            next = record.next(Account::Active);
        }
        let closed = {
            let (_, entry, mut chunks, _, budget, buffers) = sender.split();
            let mut released = batch::Batch::<E::Mode>::wire_bytes(bytes);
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
                        if let chunk::Node::Retained(source) = front.get_mut() {
                            while let Some(bytes) = source.front() {
                                let len = bytes.len();
                                if len > *offset {
                                    break;
                                }
                                *offset -= len;
                                let resident = unsafe {
                                    <E::Mode as release::raw::Dispatch>::pop(
                                        source,
                                        len,
                                        &mut released.proof,
                                    )
                                };
                                released.budget.resident_bytes += resident;
                                released.budget.segments += 1;
                            }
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
                entry.finish = outbound::Finish::Acked;
            }
            let start = entry.head_offset();
            if entry.cursor.index.is_some()
                && let Some(removed) =
                    NonZero::new(start.saturating_sub(entry.cursor.start) as usize)
            {
                match pool::View::from(&chunks).iter().next_with_index() {
                    Some((index, chunk::Node::Retained(_)))
                        if entry.cursor.index == Some(index) =>
                    {
                        // SAFETY: this uninterrupted lane loan removed only a
                        // prefix of the same live head's retained chain suffix.
                        unsafe {
                            entry.cursor.segments.rebase_prefix(removed);
                        }
                        entry.cursor.start = start;
                    }
                    _ => entry.cursor.clear(),
                }
            }
            let closed = matches!(entry.finish, outbound::Finish::Acked) && buffered == 0;
            if closed {
                entry.delivery_group = None;
            }
            budget.release(released.budget, events);
            evidence.release(
                released.proof,
                admit::Source::new(id),
                release::Cause::Acked,
            );
            closed
        };
        if !closed {
            return None;
        }
        let (key, _) = registry.find::<true>(id)?;
        let slot = sender.entry.handle().index();
        registry.side::<true>().remove(key, id, slot)?;
        sender.entry.retire(Recycle::new(control, deliveries));
        Some(id)
    }

    pub(in crate::conn::stream) fn retire_reset(
        &mut self,
        deliveries: &mut journal::Journal,
        id: Id,
        registry: &mut Table,
        control: &mut control::Pending,
    ) -> Result<Option<Id>, crate::conn::Error> {
        let Some((key, sender)) = self.bind(id, registry) else {
            return Ok(None);
        };
        if !sender.state().is_reset() {
            return Err(crate::conn::Error::Internal);
        }
        let slot = sender.entry.handle().index();
        if registry.side::<true>().remove(key, id, slot).is_none() {
            return Ok(None);
        }
        sender.entry.retire(Recycle::new(control, deliveries));
        Ok(Some(id))
    }
}
