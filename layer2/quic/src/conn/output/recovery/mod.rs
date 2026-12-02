use crate::conn::output::control::journal::storage;
use std::time;

use crate::conn::output::{journals, transmit::permit::fit};
use crate::wire::packet::header;
use crate::{conn, stream};

pub(in crate::conn) mod epochs;
pub(in crate::conn) mod timer;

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

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub fn try_loss(&mut self, now: time::Instant) -> Result<(), conn::Timing> {
        self.advance_recovery(now)
            .map_err(|error| self.fail_timing(error))
    }

    fn advance_recovery(&mut self, now: time::Instant) -> Result<(), conn::Timing> {
        if self.try_terminal(now)? {
            return Ok(());
        }
        if let Some(idle) = self.egress.recovery.timer.idle
            && now >= idle
        {
            self.close_now();
            self.peer.reconcile.insert(conn::Effects::LIFECYCLE);
            return Ok(());
        }
        let Some(deadline) = fit::loss_deadline(self) else {
            return Ok(());
        };
        if now < deadline {
            return Ok(());
        }

        let conn::Machine {
            egress,
            control,
            handshake: tls,
            streams,
            ..
        } = &mut *self;
        let lost = journals::try_loss(egress, control, tls, &mut streams.state, now, false)?;
        if !lost && let Some(epoch) = egress.recovery.timer.pto_epoch {
            egress.recovery.probe.epoch = Some(epoch);
            egress.recovery.probe.allowance.arm();
            tls.crypto.arm_probes(epoch);
            if epoch == conn::Epoch::Application {
                storage::raw::arm(control);
                streams.transmit.deliveries.arm_probes();
            }
            egress.recovery.probe.count.increment();
        }
        egress.try_update_timer(&tls.keys, streams.local(), now)
    }
}
