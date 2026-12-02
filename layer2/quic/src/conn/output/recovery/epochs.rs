use crate::{
    conn::{self, output, wire::tls},
    proto::recovery::numbers,
    stream,
};
#[derive(Clone, Copy, Default)]
pub(in crate::conn) enum Discarded {
    #[default]
    Empty,
    Handshake,
}

impl Discarded {
    pub(in crate::conn) fn confirm(&mut self) {
        *self = Self::Handshake;
    }

    pub(in crate::conn) fn apply(self, received: &mut numbers::Spaces) {
        if matches!(self, Self::Handshake) {
            received.discard(conn::Epoch::Initial);
            received.discard(conn::Epoch::Handshake);
        }
    }
}

pub(in crate::conn) fn discard<const DOMAIN: u8>(
    egress: &mut output::Egress,
    handshake: &mut tls::Handshake<DOMAIN>,
    epoch: conn::Epoch,
) {
    drain(egress, handshake, epoch);
    handshake.discard(epoch);
    *epoch.bind_mut(&mut egress.recovery.spaces) = numbers::PnSpace::default();
}

fn drain<const DOMAIN: u8>(
    egress: &mut output::Egress,
    handshake: &tls::Handshake<DOMAIN>,
    epoch: conn::Epoch,
) {
    let recovery = &mut egress.recovery;
    *epoch.bind_mut(&mut recovery.streaks) = Default::default();
    if match epoch {
        conn::Epoch::Initial => handshake.keys.long.initial().is_some(),
        conn::Epoch::Handshake => handshake.keys.long.handshake().is_some(),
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

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize>
    conn::Machine<'d, DOMAIN, B, TRACKED>
{
    pub(in crate::conn) fn discard_epoch(&mut self, epoch: conn::Epoch) {
        discard(&mut self.egress, &mut self.handshake, epoch);
        self.receive.packet_numbers.discard(epoch);
        self.receive.crypto.discard(epoch);
    }

    pub(in crate::conn) fn retry_epoch(&mut self) {
        drain(&mut self.egress, &self.handshake, conn::Epoch::Initial);
        self.handshake.crypto.retry();
        let space = conn::Epoch::Initial.bind_mut(&mut self.egress.recovery.spaces);
        space.largest_acked = None;
        space.time_of_last_ack_eliciting = None;
        self.receive.packet_numbers.discard(conn::Epoch::Initial);
        self.receive.crypto.discard(conn::Epoch::Initial);
    }
}
