use std::time;

use crate::{conn, proto::recovery::rtt, wire::stream::Initiator};
use conn::{output, wire::tls::ciphers};

impl output::Egress {
    pub(in crate::conn) fn try_terminal_deadline(
        &self,
        keys: &ciphers::State,
        now: time::Instant,
    ) -> Result<time::Instant, conn::Timing> {
        let epoch = self.recovery.timer.pto_epoch.unwrap_or_else(|| {
            if self.lifecycle.handshake_confirmed && keys.has_write() {
                conn::Epoch::Application
            } else if keys.long.handshake().is_some() {
                conn::Epoch::Handshake
            } else {
                conn::Epoch::Initial
            }
        });
        let ack = if epoch == conn::Epoch::Application {
            self.recovery.peer_max_ack_delay
        } else {
            time::Duration::ZERO
        };
        let period = try_period(&self.recovery.rtt, &self.recovery.probe, ack, None)?;
        conn::Timing::try_deadline(now, conn::Timing::try_mul(period, 3)?)
    }

    pub(in crate::conn) fn try_idle_deadline<const TRACKED: usize>(
        &self,
        peer: &conn::PeerState<TRACKED>,
        last: Option<time::Instant>,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<Option<time::Instant>, conn::Timing> {
        let Some(last) = last else {
            return Ok(None);
        };
        let peer_ms = peer
            .transport_params
            .as_ref()
            .map(|params| params.timing().idle_ms())
            .unwrap_or(0);
        let millis = match (peer.local_max_idle_ms, peer_ms) {
            (0, 0) => return Ok(None),
            (0, peer) => peer,
            (local, 0) => local,
            (local, peer) => local.min(peer),
        };
        let ack = if self.lifecycle.state == conn::State::Established {
            self.recovery.peer_max_ack_delay
        } else {
            time::Duration::ZERO
        };
        let floor = conn::Timing::try_mul(try_pto(&self.recovery.rtt, ack, admitted)?, 3)?;
        conn::Timing::try_deadline(last, time::Duration::from_millis(millis).max(floor)).map(Some)
    }

    pub(in crate::conn) fn try_prepare_timer<const TRACKED: usize>(
        &self,
        keys: &ciphers::State,
        peer: &conn::PeerState<TRACKED>,
        now: time::Instant,
        changed: bool,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<output::Timer, conn::Timing> {
        let (loss, pto_epoch) = self.try_loss_timer(keys, peer.local, now, None, admitted)?;
        let idle = if changed {
            self.try_idle_deadline(peer, self.activity.last_activity, admitted)?
        } else {
            self.recovery.timer.idle
        };
        Ok(output::Timer {
            loss,
            pto_epoch,
            idle,
        })
    }

    pub(in crate::conn::output) fn try_datagram_timer<const TRACKED: usize>(
        &self,
        keys: &ciphers::State,
        peer: &conn::PeerState<TRACKED>,
        now: time::Instant,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<output::Timer, conn::Timing> {
        let (loss, pto_epoch) = self.try_loss_timer(keys, peer.local, now, Some(now), admitted)?;
        let idle = if self.activity.ack_eliciting_sent_since_last_receive {
            self.recovery.timer.idle
        } else {
            self.try_idle_deadline(peer, Some(now), admitted)?
        };
        Ok(output::Timer {
            loss,
            pto_epoch,
            idle,
        })
    }

    pub(in crate::conn) fn try_update_timer(
        &mut self,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
    ) -> Result<(), conn::Timing> {
        let (loss, epoch) = self.try_loss_timer(keys, local, now, None, None)?;
        self.recovery.timer.loss = loss;
        self.recovery.timer.pto_epoch = epoch;
        Ok(())
    }

    pub(in crate::conn::output) fn timer_validated(&self, local: Initiator) -> bool {
        matches!(local, Initiator::Server)
            || self.lifecycle.handshake_confirmed
            || conn::Epoch::Handshake
                .bind(&self.recovery.spaces)
                .largest_acked
                .is_some()
    }

    fn try_loss_timer(
        &self,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
        datagram: Option<time::Instant>,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<(Option<time::Instant>, Option<conn::Epoch>), conn::Timing> {
        let lifecycle = &self.lifecycle;
        let recovery = &self.recovery;
        let spaces = &recovery.spaces;
        let rtt = &recovery.rtt;
        let probe = &recovery.probe;
        let peer_max_ack_delay = &recovery.peer_max_ack_delay;
        let journals = &recovery.packet_journals;
        let mut rack: Option<time::Instant> = None;
        for (epoch, space) in conn::Epoch::ALL.into_iter().zip(spaces) {
            let Some(largest) = space.largest_acked else {
                continue;
            };
            if let Some(sent) = journals.loss_sent(epoch, largest) {
                rack = Some(rack.map_or(sent, |previous| previous.min(sent)));
            }
        }
        if let Some(sent) = rack {
            let instant = conn::Timing::try_deadline(sent, rtt.try_delay()?)?;
            return Ok((Some(instant), None));
        }

        let mut pto: Option<(time::Instant, conn::Epoch)> = None;
        let mut periods = [None; 2];
        for (epoch, space) in conn::Epoch::ALL.into_iter().zip(spaces) {
            if epoch == conn::Epoch::Application && !lifecycle.handshake_confirmed {
                continue;
            }
            let incoming = (epoch == conn::Epoch::Application)
                .then_some(datagram)
                .flatten();
            if (incoming.is_some() || journals.has_elicit(epoch))
                && let Some(instant) = incoming.or(space.time_of_last_ack_eliciting)
            {
                let with_ack = epoch == conn::Epoch::Application && !peer_max_ack_delay.is_zero();
                let period = match periods[with_ack as usize] {
                    Some(period) => period,
                    None => {
                        let ack = if with_ack {
                            *peer_max_ack_delay
                        } else {
                            time::Duration::ZERO
                        };
                        let period = try_period(rtt, probe, ack, admitted)?;
                        periods[with_ack as usize] = Some(period);
                        period
                    }
                };
                let deadline = conn::Timing::try_deadline(instant, period)?;
                if pto.is_none_or(|prior| deadline < prior.0) {
                    pto = Some((deadline, epoch));
                }
            }
        }
        if pto.is_none() && lifecycle.sent_initial && !self.timer_validated(local) {
            let epoch = if keys.long.handshake().is_some() {
                conn::Epoch::Handshake
            } else if keys.long.initial().is_some() {
                conn::Epoch::Initial
            } else {
                return Ok((None, None));
            };
            let period = try_period(rtt, probe, time::Duration::ZERO, admitted)?;
            pto = Some((conn::Timing::try_deadline(now, period)?, epoch));
        }
        Ok(pto.unzip())
    }
}

fn try_pto(
    rtt: &rtt::RttTracker,
    ack: time::Duration,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<time::Duration, conn::Timing> {
    match admitted {
        Some((delay, pto)) if delay == ack => Ok(pto),
        _ => rtt.try_pto(ack),
    }
}

fn try_period(
    rtt: &rtt::RttTracker,
    probe: &output::Probe,
    ack: time::Duration,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<time::Duration, conn::Timing> {
    conn::Timing::try_mul(try_pto(rtt, ack, admitted)?, probe.count.backoff())
}
