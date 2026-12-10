use crate::conn::wire::{
    ingress::{
        events,
        frames::{self, record},
    },
    scratch,
};
use crate::conn::{
    self,
    output::control,
    stream::{
        event::queue::Permit,
        resident::slot::store::recv::map,
        state::{State, receive::credits},
    },
};
use crate::errors::detail;
use crate::stream;
use crate::wire::frame;
use o3::base::Either;
use record::{Kind, Status, records::Datagrams};

pub(super) fn reserve<B: stream::Recv>(
    records: &mut record::Records<'_, '_, '_, '_, '_, '_, '_, '_>,
    state: &mut State<'_, B>,
    buffers: &mut scratch::Buffers,
) -> Result<(usize, credits::Recorded), detail::Plan> {
    records.sort();
    let mut recv = 0;
    let mut send = 0;
    let mut resident = 0;
    let mut events = 0;
    let mut bytes = 0_u64;
    let mut order = records.receives.as_slice();
    while let Some(group) = record::Group::take(&mut order, records.frames) {
        let impact = group.plan(state, buffers.streams.shadow(), &mut buffers.ranges)?;
        records.payloads.add_bytes(impact.accepted_bytes)?;
        recv += usize::from(impact.stream);
        resident += usize::from(impact.resident);
        events += usize::from(impact.event);
        bytes = bytes
            .checked_add(impact.flow_control_bytes)
            .ok_or(detail::Plan::Credit {
                current: bytes,
                additional: impact.flow_control_bytes,
            })?;
    }
    let mut order = records.sends.as_slice();
    let mut receives = records.receives.as_slice();
    while let Some(mut group) = record::Group::take(&mut order, records.frames) {
        let Some(impact) = state.plan_send(group.id, !group.from_terminal.is_empty())? else {
            continue;
        };
        group.admit_stops(impact.key);
        events += usize::from(impact.event);
        send += usize::from(impact.stream);
        resident += usize::from(impact.key.is_none() && !group.has_recv(&mut receives));
    }
    detail::Slot::Receive.check(recv, state.receive.map.parts().available())?;
    detail::Slot::Send.check(send, state.transmit.map.vacancy())?;
    detail::Slot::Resident.check(resident, state.resident.available())?;
    Ok((events, state.receive.connection_window.try_record(bytes)?))
}

pub(super) fn deliver<
    B: stream::Recv,
    I: Copy,
    F: Copy,
    E: events::Sink<I, F>,
    const TRACKED: usize,
>(
    records: &[record::FrameRecord<'_>],
    state: &mut State<'_, B>,
    ctrl: &mut control::State,
    events: &mut Permit<'_>,
    mut dgrams: Datagrams<'_, B>,
    peer: &mut conn::PeerState<TRACKED>,
    observer: &mut events::Datagram<'_, I, F, E>,
) -> frames::Disposition {
    for record in records {
        let id = record.id;
        match &record.kind {
            Kind::Datagram(data) if data.payload.is_some() => {
                let value = match &mut dgrams.values {
                    Either::Left(one) => one.take(),
                    Either::Right(many) => many.next(),
                };
                let Some(value) = value else {
                    return frames::Disposition::Drop;
                };
                dgrams.queue.push_back(value);
            }
            Kind::Stream(stream) => match stream.admission {
                Status::Drop => {}
                Status::Stream => state.open_peer(id),
                Status::Transient => {
                    state.open_peer(id);
                    if state.is_recv_done(id) {
                        continue;
                    }
                    let plan = stream.payload.record;
                    let State {
                        resident: table,
                        receive: recv,
                        ..
                    } = &mut *state;
                    let mut slots = recv.map.parts();
                    let Some(mut slot) = slots.install(id, stream.key, table) else {
                        continue;
                    };
                    slot.observe(stream.offset, plan, stream.boundary);
                    if plan.len() != 0 || matches!(stream.boundary, frame::Boundary::End) {
                        slot.push_read(events, table);
                    }
                }
            },
            Kind::Reset(reset) => {
                if let Some(free) = reset.free {
                    state.open_peer(id);
                    if state.is_recv_done(id) {
                        continue;
                    }
                    let State {
                        resident: table,
                        receive: recv,
                        ..
                    } = &mut *state;
                    let mut slots = recv.map.parts();
                    let retire = match slots.prepared(id, reset.key, table) {
                        map::Slot::Occupied(mut slot) => {
                            slot.reset(reset.end.get());
                            slot.push_reset(events, table, reset.code);
                            match slot.try_reclaim() {
                                Ok(reclaim) => {
                                    reclaim.remove::<false>(table, ctrl, None);
                                    true
                                }
                                Err(slot) => {
                                    slot.retain(ctrl);
                                    false
                                }
                            }
                        }
                        map::Slot::Vacant => {
                            events.reset_orphan(id, reset.code);
                            true
                        }
                        map::Slot::Unavailable => continue,
                    };
                    state.receive.connection_window.release(free);
                    if retire {
                        state.close_recv(id, ctrl);
                    }
                }
            }
            Kind::Stop(stop) if stop.admitted => {
                if let Err(error) =
                    stop.action
                        .apply(id, state, ctrl, events, peer, &mut observer.delivery)
                {
                    observer.diagnostic(&detail::Diagnostic::Send { id, error });
                    return frames::Disposition::Drop;
                }
            }
            _ => {}
        }
    }
    frames::Disposition::Commit
}
