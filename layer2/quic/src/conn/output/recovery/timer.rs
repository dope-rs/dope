use std::time;

use crate::{
    conn,
    proto::{
        param,
        recovery::{numbers, rtt},
    },
    stream,
    wire::stream::Initiator,
};
use conn::{output, wire::tls::ciphers};

pub(in crate::conn) struct Timer<'a> {
    activity: &'a output::Activity,
    lifecycle: &'a output::Lifecycle,
    spaces: &'a [numbers::PnSpace; 3],
    rtt: &'a rtt::RttTracker,
    probe: &'a output::Probe,
    timer: &'a output::Timer,
    peer_max_ack_delay: &'a time::Duration,
    journals: &'a output::journals::Table,
    keys: &'a ciphers::State,
    local: Initiator,
    params: &'a Option<param::Set>,
    idle_ms: u64,
}

impl<'a> Timer<'a> {
    pub(in crate::conn) fn new<'d, const DOMAIN: u8, B: stream::Recv>(
        machine: &'a conn::Machine<'d, DOMAIN, B>,
    ) -> Self {
        let egress = &machine.egress;
        Self::from_parts(
            &egress.activity,
            &egress.lifecycle,
            &egress.recovery.spaces,
            &egress.recovery.rtt,
            &egress.recovery.probe,
            &egress.recovery.timer,
            &egress.recovery.peer_max_ack_delay,
            &egress.recovery.packet_journals,
            &machine.handshake.keys,
            machine.peer.local,
            &machine.peer.transport_params,
            machine.peer.local_max_idle_ms,
        )
    }

    pub(in crate::conn::output) fn from_parts(
        activity: &'a output::Activity,
        lifecycle: &'a output::Lifecycle,
        spaces: &'a [numbers::PnSpace; 3],
        rtt: &'a rtt::RttTracker,
        probe: &'a output::Probe,
        timer: &'a output::Timer,
        peer_max_ack_delay: &'a time::Duration,
        journals: &'a output::journals::Table,
        keys: &'a ciphers::State,
        local: Initiator,
        params: &'a Option<param::Set>,
        idle_ms: u64,
    ) -> Self {
        Self {
            activity,
            lifecycle,
            spaces,
            rtt,
            probe,
            timer,
            peer_max_ack_delay,
            journals,
            keys,
            local,
            params,
            idle_ms,
        }
    }

    pub(in crate::conn) fn idle(&self) -> Option<time::Instant> {
        self.timer.idle
    }

    pub(in crate::conn) fn try_terminal(
        &self,
        now: time::Instant,
    ) -> Result<time::Instant, conn::Timing> {
        let epoch = self.timer.pto_epoch.unwrap_or_else(|| {
            if self.lifecycle.handshake_confirmed && self.keys.has_write() {
                conn::Epoch::Application
            } else if self.keys.long.handshake().is_some() {
                conn::Epoch::Handshake
            } else {
                conn::Epoch::Initial
            }
        });
        let ack = if epoch == conn::Epoch::Application {
            *self.peer_max_ack_delay
        } else {
            time::Duration::ZERO
        };
        let period = Self::try_period(self.rtt, self.probe, ack, None)?;
        conn::Timing::try_deadline(now, conn::Timing::try_mul(period, 3)?)
    }

    pub(in crate::conn) fn try_activity(
        &self,
        last: Option<time::Instant>,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<Option<time::Instant>, conn::Timing> {
        let Some(last) = last else {
            return Ok(None);
        };
        let peer_ms = self
            .params
            .as_ref()
            .map(|params| params.timing().idle_ms())
            .unwrap_or(0);
        let millis = match (self.idle_ms, peer_ms) {
            (0, 0) => return Ok(None),
            (0, peer) => peer,
            (local, 0) => local,
            (local, peer) => local.min(peer),
        };
        let ack = if self.lifecycle.state == conn::State::Established {
            *self.peer_max_ack_delay
        } else {
            time::Duration::ZERO
        };
        let floor = conn::Timing::try_mul(Self::try_pto(self.rtt, ack, admitted)?, 3)?;
        conn::Timing::try_deadline(last, time::Duration::from_millis(millis).max(floor)).map(Some)
    }

    pub(in crate::conn) fn try_prepare(
        &self,
        now: time::Instant,
        changed: bool,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<output::Timer, conn::Timing> {
        let (loss, epoch) = Self::try_loss(
            self.lifecycle,
            self.spaces,
            self.rtt,
            self.probe,
            self.peer_max_ack_delay,
            self.journals,
            self.keys,
            self.local,
            now,
            None,
            admitted,
        )?;
        let idle = if changed {
            self.try_activity(self.activity.last_activity, admitted)?
        } else {
            self.idle()
        };
        Ok(output::Timer {
            loss,
            pto_epoch: epoch,
            idle,
        })
    }

    pub(in crate::conn::output) fn try_datagram(
        &self,
        now: time::Instant,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<output::Timer, conn::Timing> {
        let (loss, epoch) = Self::try_loss(
            self.lifecycle,
            self.spaces,
            self.rtt,
            self.probe,
            self.peer_max_ack_delay,
            self.journals,
            self.keys,
            self.local,
            now,
            Some(now),
            admitted,
        )?;
        let idle = if self.activity.ack_eliciting_sent_since_last_receive {
            self.idle()
        } else {
            self.try_activity(Some(now), admitted)?
        };
        Ok(output::Timer {
            loss,
            pto_epoch: epoch,
            idle,
        })
    }

    pub(in crate::conn) fn try_update(
        egress: &mut output::Egress,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
    ) -> Result<(), conn::Timing> {
        let (loss, epoch) = Self::try_loss(
            &egress.lifecycle,
            &egress.recovery.spaces,
            &egress.recovery.rtt,
            &egress.recovery.probe,
            &egress.recovery.peer_max_ack_delay,
            &egress.recovery.packet_journals,
            keys,
            local,
            now,
            None,
            None,
        )?;
        egress.recovery.timer.loss = loss;
        egress.recovery.timer.pto_epoch = epoch;
        Ok(())
    }

    pub(super) fn is_validated(egress: &output::Egress, local: Initiator) -> bool {
        Self::validated(&egress.lifecycle, &egress.recovery.spaces, local)
    }

    fn validated(
        lifecycle: &output::Lifecycle,
        spaces: &[numbers::PnSpace; 3],
        local: Initiator,
    ) -> bool {
        matches!(local, Initiator::Server)
            || lifecycle.handshake_confirmed
            || conn::Epoch::Handshake
                .bind(spaces)
                .largest_acked
                .is_some()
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
        conn::Timing::try_mul(
            Self::try_pto(rtt, ack, admitted)?,
            probe.count.backoff(),
        )
    }

    fn try_loss(
        lifecycle: &output::Lifecycle,
        spaces: &[numbers::PnSpace; 3],
        rtt: &rtt::RttTracker,
        probe: &output::Probe,
        peer_max_ack_delay: &time::Duration,
        journals: &output::journals::Table,
        keys: &ciphers::State,
        local: Initiator,
        now: time::Instant,
        datagram: Option<time::Instant>,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<(Option<time::Instant>, Option<conn::Epoch>), conn::Timing> {
        let mut rack: Option<time::Instant> = None;
        for (epoch, space) in conn::Epoch::ALL.into_iter().zip(spaces) {
            let Some(largest) = space.largest_acked else {
                continue;
            };
            if let Some(sent) = journals.space(epoch).loss_sent(largest) {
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
            if (incoming.is_some() || journals.space(epoch).has_elicit())
                && let Some(instant) = incoming.or(space.time_of_last_ack_eliciting)
            {
                let with_ack = epoch == conn::Epoch::Application
                    && !peer_max_ack_delay.is_zero();
                let period = match periods[with_ack as usize] {
                    Some(period) => period,
                    None => {
                        let ack = if with_ack {
                            *peer_max_ack_delay
                        } else {
                            time::Duration::ZERO
                        };
                        let period = Self::try_period(rtt, probe, ack, admitted)?;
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
        if pto.is_none() && lifecycle.sent_initial && !Self::validated(lifecycle, spaces, local) {
            let epoch = if keys.long.handshake().is_some() {
                conn::Epoch::Handshake
            } else if keys.long.initial().is_some() {
                conn::Epoch::Initial
            } else {
                return Ok((None, None));
            };
            let period = Self::try_period(rtt, probe, time::Duration::ZERO, admitted)?;
            pto = Some((conn::Timing::try_deadline(now, period)?, epoch));
        }
        Ok(pto.unzip())
    }
}
