use crate::{
    conn::{self, output, wire::tls},
    proto::recovery::numbers,
};
pub(in crate::conn) fn discard<const DOMAIN: u8>(
    egress: &mut output::Egress,
    tls: &mut tls::Handshake<DOMAIN>,
    epoch: conn::Epoch,
) {
    drain(egress, tls, epoch);
    tls.discard(epoch);
    *epoch.bind_mut(&mut egress.recovery.spaces) = numbers::PnSpace::default();
}

pub(in crate::conn) fn drain<const DOMAIN: u8>(
    egress: &mut output::Egress,
    tls: &tls::Handshake<DOMAIN>,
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
}
