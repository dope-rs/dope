use crate::conn::{
    self, Epoch, State, Timing,
    output::{Activity, Egress, Lifecycle, Probe, Timer, journals::table},
    wire::tls::ciphers,
};
use crate::proto::recovery::{RttTracker, numbers};
use crate::wire::stream::Initiator;
use std::time;

pub(in crate::conn::output) struct Input<'a> {
    pub life: &'a Lifecycle,
    pub activity: &'a Activity,
    pub spaces: &'a [numbers::PnSpace; 3],
    pub rtt: &'a RttTracker,
    pub probe: &'a Probe,
    pub delay: &'a time::Duration,
    pub previous: &'a Timer,
    pub journals: table::View<'a>,
}

pub(in crate::conn::output) fn input(egress: &Egress) -> Input<'_> {
    let recovery = &egress.recovery;
    Input {
        life: &egress.lifecycle,
        activity: &egress.activity,
        spaces: &recovery.spaces,
        rtt: &recovery.rtt,
        probe: &recovery.probe,
        delay: &recovery.peer_max_ack_delay,
        previous: &recovery.timer,
        journals: recovery.packet_journals.table(),
    }
}

pub(in crate::conn::output) fn is_validated(
    life: &Lifecycle,
    spaces: &[numbers::PnSpace; 3],
    local: Initiator,
) -> bool {
    matches!(local, Initiator::Server)
        || life.handshake_confirmed
        || Epoch::Handshake.bind(spaces).largest_acked.is_some()
}

pub(in crate::conn::output) fn try_idle<const TRACKED: usize>(
    life: &Lifecycle,
    rtt: &RttTracker,
    delay: time::Duration,
    peer: &conn::PeerState<TRACKED>,
    last: Option<time::Instant>,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<Option<time::Instant>, Timing> {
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
    let ack = if life.state == State::Established {
        delay
    } else {
        time::Duration::ZERO
    };
    let floor = Timing::try_mul(try_pto(rtt, ack, admitted)?, 3)?;
    Timing::try_deadline(last, time::Duration::from_millis(millis).max(floor)).map(Some)
}

pub(in crate::conn::output) fn try_prepare<const TRACKED: usize>(
    input: &Input<'_>,
    keys: &ciphers::State,
    peer: &conn::PeerState<TRACKED>,
    now: time::Instant,
    datagram: Option<time::Instant>,
    changed: bool,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<Timer, Timing> {
    let (loss, epoch) = try_loss(input, keys, peer.local, now, datagram, admitted)?;
    let idle = if changed {
        try_idle(
            input.life,
            input.rtt,
            *input.delay,
            peer,
            datagram.or(input.activity.last_activity),
            admitted,
        )?
    } else {
        input.previous.idle
    };
    Ok(Timer {
        loss,
        pto_epoch: epoch,
        idle,
    })
}

pub(in crate::conn::output) fn try_loss(
    input: &Input<'_>,
    keys: &ciphers::State,
    local: Initiator,
    now: time::Instant,
    datagram: Option<time::Instant>,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<(Option<time::Instant>, Option<Epoch>), Timing> {
    let life = input.life;
    let spaces = input.spaces;
    let rtt = input.rtt;
    let probe = input.probe;
    let delay = input.delay;
    let journals = &input.journals;
    let mut rack: Option<time::Instant> = None;
    for (epoch, space) in Epoch::ALL.into_iter().zip(spaces) {
        let Some(largest) = space.largest_acked else {
            continue;
        };
        if let Some(sent) = journals.loss_sent(epoch, largest) {
            rack = Some(rack.map_or(sent, |previous| previous.min(sent)));
        }
    }
    if let Some(sent) = rack {
        let instant = Timing::try_deadline(sent, rtt.try_delay()?)?;
        return Ok((Some(instant), None));
    }

    let mut pto: Option<(time::Instant, Epoch)> = None;
    let mut periods = [None; 2];
    for (epoch, space) in Epoch::ALL.into_iter().zip(spaces) {
        if epoch == Epoch::Application && !life.handshake_confirmed {
            continue;
        }
        let incoming = (epoch == Epoch::Application).then_some(datagram).flatten();
        if (incoming.is_some() || journals.has_elicit(epoch))
            && let Some(instant) = incoming.or(space.time_of_last_ack_eliciting)
        {
            let with_ack = epoch == Epoch::Application && !delay.is_zero();
            let period = match periods[with_ack as usize] {
                Some(period) => period,
                None => {
                    let ack = if with_ack {
                        *delay
                    } else {
                        time::Duration::ZERO
                    };
                    let period = try_period(rtt, probe, ack, admitted)?;
                    periods[with_ack as usize] = Some(period);
                    period
                }
            };
            let deadline = Timing::try_deadline(instant, period)?;
            if pto.is_none_or(|prior| deadline < prior.0) {
                pto = Some((deadline, epoch));
            }
        }
    }
    if pto.is_none() && life.sent_initial && !is_validated(life, spaces, local) {
        let epoch = if keys.long.handshake().is_some() {
            Epoch::Handshake
        } else if keys.long.initial().is_some() {
            Epoch::Initial
        } else {
            return Ok((None, None));
        };
        let period = try_period(rtt, probe, time::Duration::ZERO, admitted)?;
        pto = Some((Timing::try_deadline(now, period)?, epoch));
    }
    Ok(pto.unzip())
}

pub(in crate::conn::output) fn try_pto(
    rtt: &RttTracker,
    ack: time::Duration,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<time::Duration, Timing> {
    match admitted {
        Some((delay, pto)) if delay == ack => Ok(pto),
        _ => rtt.try_pto(ack),
    }
}

pub(in crate::conn::output) fn try_period(
    rtt: &RttTracker,
    probe: &Probe,
    ack: time::Duration,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<time::Duration, Timing> {
    Timing::try_mul(try_pto(rtt, ack, admitted)?, probe.count.backoff())
}
