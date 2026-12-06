use crate::conn::{
    self,
    output::{self, cc, journals},
    wire::path,
};
use crate::proto::recovery::{numbers, pmtud};
use crate::stream;

impl journals::Sent {
    pub(in crate::conn::output::transmit) fn commit<
        K: numbers::Space,
        const DOMAIN: u8,
        B: stream::Recv,
        const TRACKED: usize,
        const CLOSE: bool,
        const PTO: bool,
        const QUEUED: bool,
    >(
        self,
        conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
        ack: numbers::AckCommit,
        route: path::OutputRoute,
        pmtu: Option<pmtud::Probe>,
        amp: output::AmpSent,
    ) {
        use output::Consumption;

        let included = ack.is_included();
        ack.apply(&mut conn.receive.packet_numbers);
        let number = self.pn;
        let now = self.sent_time;
        let bytes = usize::from(self.bytes_sent.get());
        let tx = self.transmission;
        let flight = tx.is_flight();
        if flight && tx.is_eliciting() {
            let space = K::EPOCH.bind_mut(&mut conn.protocol.egress.recovery.spaces);
            space.time_of_last_ack_eliciting = Some(now);
        }
        let outer = conn.protocol.egress.activity.commit_amp(amp);
        let probe = if flight {
            pmtu.and_then(|size| {
                cc::Packet::from_epoch(K::EPOCH, number).map(|packet| (packet, size))
            })
        } else {
            None
        };
        conn.protocol
            .egress
            .cc
            .packet_sent(bytes as u64, flight, now, probe);
        if PTO {
            match conn.protocol.egress.recovery.probe.allowance.consume() {
                Consumption::Exhausted | Consumption::Drained => {
                    conn.protocol.egress.recovery.probe.epoch = None;
                }
                Consumption::Remaining => {}
            }
        }
        if tx.is_eliciting()
            && !conn
                .protocol
                .egress
                .activity
                .ack_eliciting_sent_since_last_receive
        {
            conn.protocol.egress.activity.last_activity = Some(now);
            conn.protocol
                .egress
                .activity
                .ack_eliciting_sent_since_last_receive = true;
        }
        if CLOSE {
            conn.protocol.egress.lifecycle.close_sent();
        }
        if K::EPOCH == conn::Epoch::Application && included {
            conn.protocol.handshake.keys.confirm();
        }
        let effects =
            conn.protocol
                .path
                .transmit(route.path(), bytes, outer, &conn.protocol.control);
        conn.peer.reconcile.merge(effects);
        if QUEUED && tx.is_eliciting() {
            conn.protocol.egress.datagrams.pop_front();
        }
    }
}
