use crate::conn::output::journals::{
    pools,
    table::{Table, try_loss},
};
use crate::conn::{
    output::{cc, control::journal::storage, recovery},
    stream::{
        event::queue,
        state::{State, transmit::log::acks},
    },
    wire::ingress::frames::{self, record::Ack},
};
use crate::proto::param::DEFAULT_ACK_DELAY_EXPONENT;
use crate::{conn, stream, stream::release};
use std::time;

pub(in crate::conn) fn apply<'d, const DOMAIN: u8, B, J, E, const TRACKED: usize>(
    record: &Ack<'_>,
    protocol: &mut conn::Protocol<DOMAIN>,
    streams: &mut State<'d, B>,
    events: &mut queue::Pending,
    peer: &mut conn::PeerState<TRACKED>,
    meta: &frames::PacketMeta,
    observer: &mut release::Bound<'_, J, E>,
) -> Result<(), conn::Error>
where
    B: stream::Recv,
    J: Copy,
    E: release::Sink<J>,
{
    let conn::Protocol {
        egress,
        control,
        handshake: session,
        ..
    } = protocol;
    let epoch = meta.epoch();
    let now = meta.now;
    let ranges = &record.ranges;
    let largest = ranges.largest();
    let space = epoch.bind_mut(&mut egress.recovery.spaces);
    let mut changed = space.largest_acked.is_none_or(|prior| largest > prior);
    if changed {
        space.largest_acked = Some(largest);
    }
    if epoch == conn::Epoch::Application {
        session.keys.acknowledge(largest, now);
    }
    let delay = if epoch == conn::Epoch::Application && egress.lifecycle.handshake_confirmed {
        let shift = match &peer.transport_params {
            Some(params) => params.timing().ack_exponent(),
            None => DEFAULT_ACK_DELAY_EXPONENT,
        };
        let max = egress.recovery.peer_max_ack_delay;
        record
            .delay
            .get()
            .checked_mul(1_u64 << shift)
            .map_or(max, time::Duration::from_micros)
            .min(max)
    } else {
        time::Duration::ZERO
    };
    let effects = &mut peer.reconcile;
    effects.project(conn::DeadlineMode::Earlier);
    let local = streams.local();
    let valid = egress.is_validated(local);
    let mut sample = None;
    let mut elicits = false;
    let (result, boundary) = {
        let Table {
            rings,
            pools,
            len: total,
            flight,
        } = &mut egress.recovery.packet_journals;
        let ring = epoch.bind_mut(rings);
        if ring
            .values()
            .next()
            .is_none_or(|packet| packet.pn.get() > largest)
        {
            (Ok(()), Some(largest))
        } else {
            let (first, mut rest) = ranges.spans();
            let mut current = Some(first);
            let mut boundary = None;
            let result = ring.retain::<true, _>(total, |scan| {
                let result = 'packets: loop {
                    let Some(mut row) = scan.next() else {
                        break Ok(());
                    };
                    let packet = row.packet();
                    let selected = loop {
                        let Some(span) = current else {
                            break 'packets Ok(());
                        };
                        if packet.pn.get() > span.largest() {
                            break false;
                        }
                        boundary.get_or_insert(span.largest());
                        if packet.pn.get() >= span.smallest() {
                            break true;
                        }
                        current = rest.next();
                    };
                    if selected {
                        let packet = row.remove();
                        *flight -= packet.flight();
                        let crypto = packet.crypto;
                        let (controls, sends) = pools::raw::drain(pools, packet);
                        changed = true;
                        elicits |= packet.transmission.is_eliciting();
                        if packet.pn.get() == largest {
                            sample = Some(now.saturating_duration_since(packet.sent_time));
                        }
                        egress.cc.packet_acked(
                            u64::from(packet.bytes_sent.get()),
                            packet.sent_time,
                            packet.transmission.is_flight(),
                            cc::Packet::from_epoch(epoch, packet.pn),
                        );
                        if let Some(handle) = crypto {
                            session.crypto.acknowledge(handle);
                        }
                        for handle in controls {
                            if let Err(error) = storage::raw::ack(
                                control,
                                handle,
                                streams,
                                events,
                                observer.sink,
                                observer.identity,
                            ) {
                                break 'packets Err(error);
                            }
                        }
                        for handle in sends {
                            acks::acknowledge(
                                streams,
                                events,
                                effects,
                                handle,
                                control,
                                observer.sink,
                                observer.identity,
                            );
                        }
                    } else {
                        if boundary.take().is_some() {
                            packet.transmission.mark_after();
                        }
                        row.keep();
                    }
                };
                if boundary.is_some()
                    && let Some(mut row) = scan.next()
                {
                    row.packet().transmission.mark_after();
                    boundary = None;
                }
                result
            });
            if result.is_ok()
                && let Some(span) = current
            {
                boundary.get_or_insert(span.largest());
            }
            (result, boundary)
        }
    };
    if valid && elicits {
        egress.recovery.probe.count.reset();
    }
    if let Some(boundary) = boundary {
        epoch
            .bind_mut(&mut egress.recovery.streaks)
            .acknowledged(boundary);
    }
    result?;
    if elicits && let Some(sample) = sample {
        let recovery = &mut egress.recovery;
        if recovery.rtt.update(sample, delay).is_break() {
            for (streak, space) in recovery.streaks.iter_mut().zip(&recovery.spaces) {
                *streak = recovery::Streak {
                    first: None,
                    next_pn: space.next_pn,
                };
            }
        }
    }
    let lost = try_loss(egress, control, session, streams, now, changed)?;
    if changed || lost {
        egress.try_update(&session.keys, local, now)?;
    }
    Ok(())
}
