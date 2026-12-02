use std::{num, time};

use crate::conn;
use crate::conn::output::{Activity, control};
use crate::conn::wire::path;
use crate::proto::path::Peer;
use crate::proto::recovery::{numbers, pmtud};
use crate::wire::packet::cid;

impl path::State {
    pub(in crate::conn) fn output_deadline(&self) -> Option<time::Instant> {
        self.address
            .next_validation()
            .and_then(|(_, item)| item.deadline())
    }

    pub(in crate::conn) fn output_is_retry_due(&self, now: time::Instant) -> bool {
        self.address
            .next_validation()
            .is_some_and(|(_, item)| item.is_retry_due(now))
    }

    pub(in crate::conn) fn output_max_overhead(&self) -> usize {
        self.address
            .active
            .into_iter()
            .chain(self.address.observed.iter().map(|path| path.address))
            .map(Peer::overhead)
            .max()
            .unwrap_or(0)
    }

    pub(in crate::conn) fn output_max_payload(&self) -> num::NonZero<u16> {
        self.address
            .active
            .as_ref()
            .map_or(num::NonZero::<u16>::MAX, |peer| peer.max_payload())
    }

    pub(in crate::conn) fn output_route(
        &self,
        control: &control::Pending,
        ceiling: usize,
        packet: &numbers::Packet,
    ) -> (path::OutputRoute, &cid::Id, usize, Option<&Peer>) {
        for path in control.probe_paths() {
            if let Some(selected) = self.try_output_path(path, ceiling, packet) {
                return selected;
            }
        }
        (
            path::OutputRoute::ACTIVE,
            self.peer.id(),
            ceiling.min(usize::from(self.output_max_payload().get())),
            None,
        )
    }

    fn try_output_path(
        &self,
        path: path::Key,
        mut ceiling: usize,
        packet: &numbers::Packet,
    ) -> Option<(path::OutputRoute, &cid::Id, usize, Option<&Peer>)> {
        let observed = self.address.get(path)?;
        let cid = self.output_cid_for(path, observed)?;
        ceiling = ceiling.min(usize::from(observed.address.max_payload().get()));
        let mut expanded = observed.validated;
        if !observed.validated {
            let inner = Activity::credit(false, observed.received, observed.sent);
            let outer = Activity::credit(false, observed.outer_received, observed.outer_sent)
                .saturating_sub(observed.address.overhead() as u64);
            let room = inner.min(outer).min(usize::MAX as u64) as usize;
            expanded = room >= pmtud::BASE_PMTU as usize;
            ceiling = ceiling.min(room);
        }
        let route = path::OutputRoute { path: Some(path) };
        let minimum = 1usize
            .saturating_add(cid.len())
            .saturating_add(usize::from(packet.encoded_len()))
            .saturating_add(9)
            .saturating_add(conn::TAG_LEN);
        let minimum = if expanded {
            minimum.max(pmtud::BASE_PMTU as usize)
        } else {
            minimum
        };
        (ceiling >= minimum).then_some((route, cid, ceiling, Some(&observed.address)))
    }

    #[inline(always)]
    fn output_cid_for(
        &self,
        path: path::Key,
        observed: &path::address::state::Observed,
    ) -> Option<&cid::Id> {
        let peer = if self.address.active.as_ref() == Some(&observed.address) {
            Some(self.peer.id())
        } else if self
            .address
            .candidate
            .is_some_and(|item| item.path() == path)
        {
            self.peer.spare()
        } else if self
            .address
            .previous
            .is_some_and(|item| item.path() == path)
        {
            self.peer.previous()
        } else {
            None
        };
        peer
    }
}
