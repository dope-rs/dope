use crate::conn::{
    self,
    output::{self, cc},
    wire::path,
};
use crate::proto::recovery::numbers;
use std::time;

impl<const DOMAIN: u8, B: crate::stream::Recv, const TRACKED: usize>
    conn::Machine<'_, DOMAIN, B, TRACKED>
{
    pub(in crate::conn::output::transmit) fn commit_output<
        const CLOSE: bool,
        const PTO: bool,
        const QUEUED: bool,
    >(
        &mut self,
        epoch: conn::Epoch,
        ack: numbers::AckCommit,
        tx: output::journals::Transmission,
        bytes: usize,
        route: path::OutputRoute,
        pmtu: Option<crate::proto::recovery::pmtud::Probe>,
        number: crate::security::crypto::op::Protected<numbers::Sealing>,
        amp: output::AmpSent,
        now: time::Instant,
    ) {
        use output::Consumption;

        let included = ack.is_included();
        ack.apply(&mut self.receive.packet_numbers);
        let number = number.auth().protected();
        let flight = tx.is_flight();
        if flight && tx.is_eliciting() {
            let space = epoch.bind_mut(&mut self.egress.recovery.spaces);
            space.time_of_last_ack_eliciting = Some(now);
        }
        let outer_bytes = self.egress.activity.commit_amp(amp);
        let probe = if flight {
            pmtu.and_then(|size| cc::Packet::from_epoch(epoch, number).map(|packet| (packet, size)))
        } else {
            None
        };
        self.egress.cc.packet_sent(bytes as u64, flight, now, probe);
        if PTO {
            match self.egress.recovery.probe.allowance.consume() {
                Consumption::Exhausted | Consumption::Drained => {
                    self.egress.recovery.probe.epoch = None;
                }
                Consumption::Remaining => {}
            }
        }
        if tx.is_eliciting() && !self.egress.activity.ack_eliciting_sent_since_last_receive {
            self.egress.activity.last_activity = Some(now);
            self.egress.activity.ack_eliciting_sent_since_last_receive = true;
        }
        if CLOSE {
            self.egress.lifecycle.close_sent();
        }
        if epoch == conn::Epoch::Application && included {
            self.handshake.keys.confirm();
        }
        let effects = self
            .path
            .transmit(route.path(), bytes, outer_bytes, &self.control);
        self.peer.reconcile.merge(effects);
        if QUEUED && tx.is_eliciting() {
            self.egress.datagrams.pop_front();
        }
    }
}
