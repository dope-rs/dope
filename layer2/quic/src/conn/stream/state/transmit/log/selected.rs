use crate::conn::stream::state::transmit::{
    log::{self, NodeTag, Pair, journal},
    queue::{Map, Occupied, Phase},
};
use crate::conn::{self, stream::event};
use crate::stream::{
    Batch,
    release::{self, Observer},
    send::{self, admit},
};
use crate::wire::varint;
use event::queue;
use o3::depot::arena::slab::key;
use std::num::NonZero;

pub(super) struct Selected<'a> {
    pair: Pair<'a>,
    ledger: &'a mut journal::Ledger,
}

impl<'a> Selected<'a> {
    pub(super) fn take(
        journal: &'a mut journal::Journal,
        handle: key::Handle<NodeTag>,
    ) -> Option<Self> {
        let pair = journal.records.select(handle)?;
        if !pair.is_linked() {
            return None;
        }
        if pair.parent().is_ok_and(|group| group.active == 0) {
            let _ = pair.discard_next();
            return None;
        }
        Some(Self {
            pair,
            ledger: &mut journal.ledger,
        })
    }

    pub(super) fn commit(
        journal: &'a mut journal::Journal,
        entry: journal::Entry,
    ) -> key::Handle<NodeTag> {
        let journal::Entry { key, probe } = entry;
        let Some(mut pair) = journal.records.select(key) else {
            unreachable!("record")
        };
        if let Some(count) = probe {
            pair.advance();
            pair.node_mut().carriers = count.get();
        } else {
            Self {
                pair,
                ledger: &mut journal.ledger,
            }
            .transfer::<true>();
        }
        key
    }

    fn transfer<const RESEND: bool>(mut self) {
        let node = self.pair.node_mut();
        node.carriers = u16::from(RESEND);
        let len = node.wire_len.get();
        let Some(group) = self.pair.transfer::<RESEND>() else {
            unreachable!("transfer")
        };
        self.ledger.retry::<RESEND>(group, len);
    }

    fn retire(
        self,
        current: &mut Option<key::Handle<log::GroupTag>>,
    ) -> (usize, varint::VarInt, send::Boundary) {
        let mut pair = self.pair;
        let mut bytes = 0;
        let mut retired = 0;
        loop {
            let node = pair.node();
            bytes += usize::from(node.bytes);
            retired += 1;
            let last = (bytes, node.end, node.boundary);
            match pair.discard_next() {
                Some(next) if !next.is_linked() => {
                    pair = next;
                    continue;
                }
                Some(mut next) => {
                    let Some(group) = next.parent_mut() else {
                        unreachable!("group")
                    };
                    group.active -= retired;
                }
                None => *current = None,
            }
            self.ledger.active -= retired;
            return last;
        }
    }

    pub(super) fn acknowledge<'s, 'd, J: Copy, M: release::Mode, const TRACKED: usize>(
        mut self,
        map: &'s mut Map<'d>,
        events: &mut queue::Pending,
        effects: &mut conn::Effects<TRACKED>,
        evidence: &mut impl release::Sink<J, Mode = M>,
        identity: J,
    ) -> Option<Occupied<'s, 'd>> {
        if self.pair.node().carriers == 0 {
            let len = self.pair.node().wire_len.get();
            let Some(group) = self.pair.parent_mut() else {
                unreachable!("retry")
            };
            self.ledger.retry::<true>(group, len);
        }
        if !self.pair.is_head() {
            self.pair.detach();
            return None;
        }
        let mut sender = log::owner(self.pair.parent()).project(map);
        let id = sender.id();
        let closed = {
            let (entry, mut chunks, _, budget, buffers) = sender.parts();
            let (bytes, end, boundary) = self.retire(&mut entry.delivery_group);
            let mut released = Batch::<M>::wire_bytes(bytes);
            let empty = entry.buffered_len() == bytes;
            entry.base_offset = end;
            if empty {
                released.drain(chunks, buffers);
                entry.front = 0;
            } else {
                let mut rest = NonZero::new(bytes);
                while let Some(left) = rest {
                    rest = released.retire(&mut chunks, &mut entry.front, left, buffers);
                }
            }
            if matches!(boundary, send::Boundary::End) {
                entry.phase = Phase::Acked;
            }
            let closed = empty && matches!(entry.phase(), Phase::Acked);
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

    pub(super) fn lose(mut self) {
        match self.pair.node().carriers {
            0 => (),
            1 => self.transfer::<false>(),
            _ => self.pair.node_mut().carriers -= 1,
        }
    }
}
