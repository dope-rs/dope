use crate::conn::{
    self,
    output::{self, cc, journals},
    wire::path,
};
use crate::proto::recovery::{numbers, pmtud};
use crate::security::crypto::op;
use crate::stream;
use std::time;

pub(in crate::conn::output::transmit) fn commit<
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    const CLOSE: bool,
    const PTO: bool,
    const QUEUED: bool,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    epoch: conn::Epoch,
    ack: numbers::AckCommit,
    tx: journals::Transmission,
    bytes: usize,
    route: path::OutputRoute,
    pmtu: Option<pmtud::Probe>,
    number: op::Protected<numbers::Sealing>,
    amp: output::AmpSent,
    now: time::Instant,
) {
    use output::Consumption;

    let included = ack.is_included();
    ack.apply(&mut conn.receive.packet_numbers);
    let number = number.auth().protected();
    let flight = tx.is_flight();
    if flight && tx.is_eliciting() {
        let space = epoch.bind_mut(&mut conn.egress.recovery.spaces);
        space.time_of_last_ack_eliciting = Some(now);
    }
    let outer = conn.egress.activity.commit_amp(amp);
    let probe = if flight {
        pmtu.and_then(|size| cc::Packet::from_epoch(epoch, number).map(|packet| (packet, size)))
    } else {
        None
    };
    conn.egress.cc.packet_sent(bytes as u64, flight, now, probe);
    if PTO {
        match conn.egress.recovery.probe.allowance.consume() {
            Consumption::Exhausted | Consumption::Drained => {
                conn.egress.recovery.probe.epoch = None;
            }
            Consumption::Remaining => {}
        }
    }
    if tx.is_eliciting() && !conn.egress.activity.ack_eliciting_sent_since_last_receive {
        conn.egress.activity.last_activity = Some(now);
        conn.egress.activity.ack_eliciting_sent_since_last_receive = true;
    }
    if CLOSE {
        conn.egress.lifecycle.close_sent();
    }
    if epoch == conn::Epoch::Application && included {
        conn.handshake.keys.confirm();
    }
    let effects = conn
        .path
        .transmit(route.path(), bytes, outer, &conn.control);
    conn.peer.reconcile.merge(effects);
    if QUEUED && tx.is_eliciting() {
        conn.egress.datagrams.pop_front();
    }
}
