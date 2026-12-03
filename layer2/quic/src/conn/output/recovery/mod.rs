use std::time;

use crate::wire::packet::header;

pub(in crate::conn) mod epochs;

#[derive(Clone, Copy, Default)]
pub(in crate::conn) struct Streak {
    pub(in crate::conn::output) first: Option<(header::Number, time::Instant)>,
    pub(in crate::conn::output) next_pn: u64,
}

pub(super) enum Finding {
    Pending,
    Persistent,
}

impl Streak {
    pub(super) fn acknowledged(&mut self, pn: u64) {
        if self.first.is_some_and(|(first, _)| pn >= first.get()) {
            self.first = None;
        }
    }

    pub(super) fn lost(
        &mut self,
        pn: header::Number,
        sent: time::Instant,
        elicits: bool,
        ack_after: bool,
        limit: time::Duration,
    ) -> Finding {
        // Out-of-order losses cannot move this retained run backwards.
        if pn.get() < self.next_pn {
            return Finding::Pending;
        }
        self.next_pn = pn.get() + 1;
        let finding = if elicits {
            let first = self.first.get_or_insert((pn, sent)).1;
            if sent.saturating_duration_since(first) >= limit {
                self.first = None;
                Finding::Persistent
            } else {
                Finding::Pending
            }
        } else {
            Finding::Pending
        };
        if ack_after {
            // For this owner p, its ACK a and any later loss q across a,
            // p < a < q < largest_acked forces p out first by threshold 3.
            self.first = None;
        }
        finding
    }
}

const _: () = assert!(crate::proto::recovery::rtt::PACKET_THRESHOLD <= 3);
