use crate::{
    conn::{
        self,
        output::{self, control},
        stream::state::State,
        wire::tls,
    },
    proto::{
        path::Peer,
        recovery::{RttTracker, numbers},
    },
    stream,
};

pub(in crate::conn) fn discard<const DOMAIN: u8>(
    egress: &mut output::Egress,
    tls: &mut tls::Handshake<DOMAIN>,
    epoch: conn::Epoch,
) {
    let recovery = &mut egress.recovery;
    *epoch.bind_mut(&mut recovery.streaks) = Default::default();
    if match epoch {
        conn::Epoch::Initial => tls.keys.long.initial().is_some(),
        conn::Epoch::Handshake => tls.keys.long.handshake().is_some(),
        conn::Epoch::Application => false,
    } {
        recovery.probe.count.reset();
    }
    if recovery.probe.epoch == Some(epoch) {
        recovery.probe.allowance.clear();
        recovery.probe.epoch = None;
    }
    recovery.packet_journals.discard(epoch);
    tls.discard(epoch);
    *epoch.bind_mut(&mut recovery.spaces) = numbers::PnSpace::default();
}

pub(in crate::conn) fn restart<const RETRY: bool, const DOMAIN: u8, B: stream::Recv>(
    egress: &mut output::Egress,
    control: &mut control::State,
    tls: &mut tls::Handshake<DOMAIN>,
    streams: &mut State<'_, B>,
    peer: Option<Peer>,
) {
    let recovery = &mut egress.recovery;
    if RETRY {
        recovery.packet_journals.discard(conn::Epoch::Initial);
        *conn::Epoch::Initial.bind_mut(&mut recovery.streaks) = Default::default();
        for epoch in [conn::Epoch::Initial, conn::Epoch::Application] {
            let space = epoch.bind_mut(&mut recovery.spaces);
            space.largest_acked = None;
            space.time_of_last_ack_eliciting = None;
        }
        egress.lifecycle.sent_initial = false;
        recovery.timer.loss = None;
        recovery.timer.pto_epoch = None;
    }
    recovery
        .packet_journals
        .requeue::<false, DOMAIN, B>(control, tls, streams);
    recovery.probe.count.reset();
    recovery.probe.allowance.clear();
    recovery.probe.epoch = None;
    *conn::Epoch::Application.bind_mut(&mut recovery.streaks) = Default::default();
    recovery.rtt = RttTracker::default();
    egress.cc.restart_path(peer);
}
