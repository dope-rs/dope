use crate::conn::{
    self,
    output::journals,
    stream::state::transmit::{self, log, peer, queue},
};
use crate::stream::outbound;
use journal::Entry;
use journals::streams;
use log::journal;

mod inserts;
use o3::depot::{array, capacity::Reason};
use std::mem;

pub(in crate::conn) struct Written {
    owner: queue::Handle,
    written: outbound::Written,
}

impl Written {
    pub(in crate::conn) fn new(owner: queue::Handle, written: outbound::Written) -> Self {
        Self { owner, written }
    }
}

#[derive(Debug)]
pub(in crate::conn) enum ReserveError {
    Capacity { reason: Reason, records: usize },
    Credit { sent: u64, additional: u64 },
}

/// The completed packet retains the original queue and its admitted aggregate.
#[must_use]
pub(in crate::conn::stream::state::transmit) struct Debit<'a, 'd> {
    map: &'a mut queue::Map<'d>,
    next: usize,
}

impl<'a, 'd> Debit<'a, 'd> {
    pub(in crate::conn::stream::state::transmit) fn into_parts(
        self,
    ) -> (&'a mut queue::Map<'d>, usize) {
        (self.map, self.next)
    }
}

#[must_use]
pub(in crate::conn) struct Credit<'a> {
    peer: &'a mut peer::Peer,
    next: u64,
}

impl<'a> Credit<'a> {
    pub(in crate::conn) fn into_parts(self) -> (&'a mut peer::Peer, u64) {
        (self.peer, self.next)
    }
}

pub(in crate::conn) struct Scope<'a, 'd> {
    state: &'a mut transmit::State<'d>,
    entries: &'a mut array::Vec<Entry, { conn::PACKET_STREAM_CAPACITY }>,
    pending: usize,
    sent: u64,
}

pub(in crate::conn::stream::state::transmit) enum Insert {}

impl<'a, 'd> Scope<'a, 'd> {
    /// Each frozen selection owns a distinct prefix of the retained queue.
    pub(in crate::conn) fn try_new(
        state: &'a mut transmit::State<'d>,
        entries: &'a mut array::Vec<Entry, { conn::PACKET_STREAM_CAPACITY }>,
    ) -> Result<Self, ReserveError> {
        let mut pending = state.map.view().pending();
        let mut sent = state.peer.total_sent();
        let mut count = 0;
        for entry in entries.as_slice() {
            if let Entry::Fresh(fresh) = entry {
                let bytes = usize::from(fresh.written.len());
                pending -= bytes;
                let extra = bytes as u64;
                let Some(next) = sent.checked_add(extra) else {
                    return Err(ReserveError::Credit {
                        sent,
                        additional: extra,
                    });
                };
                sent = next;
                count += 1;
            }
        }
        if let Err(reason) = state.deliveries.try_grow(count) {
            return Err(ReserveError::Capacity {
                reason,
                records: count,
            });
        }
        Ok(Self {
            state,
            entries,
            pending,
            sent,
        })
    }

    pub(in crate::conn) fn extent(&self) -> array::Len<{ conn::PACKET_STREAM_CAPACITY }> {
        self.entries.extent()
    }

    pub(in crate::conn) fn entries(&self) -> &[Entry] {
        self.entries.as_slice()
    }

    pub(in crate::conn) fn write<'packet>(
        self,
        supply: journals::Supply<streams::Tag>,
        writer: &mut journals::Entry<'packet>,
    ) where
        'a: 'packet,
    {
        if matches!(self.entries.as_slice().last(), Some(Entry::Fresh(_))) {
            self.state.scratch_consumed = true;
        }
        for (entry, slot) in supply.consume(self.entries.drain()) {
            let handle = match entry {
                Entry::Retry(selected) => log::Candidate {
                    journal: &mut self.state.deliveries,
                    selected,
                }
                .commit(),
                Entry::Probe(selected) => log::Candidate {
                    journal: &mut self.state.deliveries,
                    selected,
                }
                .commit(),
                Entry::Fresh(fresh) => fresh.commit(self.state),
            };
            writer.push_stream(slot, handle);
        }
        queue::Map::publish(Debit {
            map: &mut self.state.map,
            next: self.pending,
        });
        peer::Peer::sent(Credit {
            peer: &mut self.state.peer,
            next: self.sent,
        });
    }
}

const _: () = {
    assert!(mem::size_of::<Scope<'static, 'static>>() == 4 * mem::size_of::<usize>());
    assert!(
        mem::size_of::<queue::Occupied<'static, 'static, Insert>>()
            == 4 * mem::size_of::<usize>()
    );
    assert!(
        mem::size_of::<Option<queue::Occupied<'static, 'static, Insert>>>()
            == mem::size_of::<queue::Occupied<'static, 'static, Insert>>()
    );
};
