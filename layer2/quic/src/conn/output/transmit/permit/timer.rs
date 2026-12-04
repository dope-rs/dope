use crate::conn::{
    Epoch, Timing,
    output::{Egress, Probe},
    wire::tls::ciphers,
};
use crate::proto::recovery::RttTracker;
use crate::wire::stream::Initiator;
use std::time;

pub(in crate::conn::output) fn try_loss(
    egress: &Egress,
    keys: &ciphers::State,
    local: Initiator,
    now: time::Instant,
    datagram: Option<time::Instant>,
    admitted: Option<(time::Duration, time::Duration)>,
) -> Result<(Option<time::Instant>, Option<Epoch>), Timing> {
    let life = &egress.lifecycle;
    let recovery = &egress.recovery;
    let spaces = &recovery.spaces;
    let rtt = &recovery.rtt;
    let probe = &recovery.probe;
    let delay = &recovery.peer_max_ack_delay;
    let journals = &recovery.packet_journals;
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
    if pto.is_none() && life.sent_initial && !egress.is_validated(local) {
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
