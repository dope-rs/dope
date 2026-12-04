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
use crate::proto::param;
use crate::stream;
use crate::wire::frame;
use events::Packet;
use record::{Kind, Status, build::Build};
use std::collections::VecDeque;

pub(super) fn reserve<B: stream::Recv>(
    records: &mut record::Records<'_, '_, '_, '_, '_, '_, '_, '_>,
    state: &mut State<'_, B>,
    buffers: &mut scratch::Buffers,
    build: &mut Build<'_>,
) -> Result<(usize, credits::Recorded), detail::Plan> {
    records.sort();
    let mut recv = 0;
    let mut send = 0;
    let mut resident = 0;
    let mut events = 0;
    let mut bytes = 0_u64;
    let mut order = records.receives.as_slice();
    while let Some(group) = record::Group::take(&mut order, records.frames) {
        let id = group.id();
        let impact = group.plan(state, &mut buffers.segments, &mut buffers.parts)?;
        build.add_bytes(impact.accepted_bytes)?;
        recv += impact.stream_slots;
        resident += usize::from(impact.stream_slots != 0 && state.resident.key(id).is_none());
        events += impact.event_slots;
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
        let id = group.id();
        let slots = if group.has_stop() {
            let impact = state.plan_stop(id)?;
            if impact.active {
                group.admit_stops(impact.key);
            }
            events += impact.event_slots;
            impact.stream_slots
        } else {
            state.plan_credit(id)?
        };
        send += slots;
        if slots != 0 && state.resident.key(id).is_none() {
            resident += usize::from(!group.has_recv(&mut receives));
        }
    }
    detail::Plan::try_capacity(
        detail::Slot::Receive,
        recv,
        state.receive.map.parts().available(),
    )?;
    detail::Plan::try_capacity(detail::Slot::Send, send, state.transmit.map.vacancy())?;
    detail::Plan::try_capacity(detail::Slot::Resident, resident, state.resident.available())?;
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
    queue: &mut VecDeque<B>,
    mut dgrams: impl Iterator<Item = B>,
    params: Option<&param::Set>,
    pending: &mut conn::Effects<TRACKED>,
    hooks: &mut E,
    identity: I,
    from: F,
    wire_len: usize,
) -> frames::Disposition {
    for record in records {
        let id = record.id;
        match &record.kind {
            Kind::Datagram(data) if data.payload.is_some() => {
                let Some(bytes) = dgrams.next() else {
                    return frames::Disposition::Drop;
                };
                queue.push_back(bytes);
            }
            Kind::Stream(stream) => match stream.admission {
                Status::Drop => {}
                Status::Stream => state.open_peer(id),
                Status::Transient => {
                    state.open_peer(id);
                    if state.is_recv_done(id) {
                        continue;
                    }
                    let plan = stream.payload.record();
                    let State {
                        resident: table,
                        receive: recv,
                        ..
                    } = &mut *state;
                    let mut slots = recv.map.parts();
                    let Some(mut slot) = slots.prepared(id, stream.key, table).insert(table) else {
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
                                    reclaim.remove(table, ctrl);
                                    true
                                }
                                Err(slot) => {
                                    slot.retain(ctrl);
                                    false
                                }
                            }
                        }
                        map::Slot::Vacant(_) => {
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
                if let Err(error) = state.try_stop(
                    stop.key, id, stop.code, params, ctrl, events, pending, hooks, identity,
                ) {
                    if let Some(sink) = hooks.packets() {
                        sink.packet(from, wire_len, &detail::Diagnostic::Send { id, error });
                    }
                    return frames::Disposition::Drop;
                }
            }
            _ => {}
        }
    }
    frames::Disposition::Commit
}
