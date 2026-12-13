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
use o3::base::Either;
use record::{
    Kind, Status,
    records::{Datagrams, Payloads},
};

#[derive(Default)]
struct Demand {
    recv: usize,
    resident: usize,
    events: usize,
    bytes: u64,
    deferred: u64,
}

impl Demand {
    fn try_receive<const OBSERVE: bool, B: stream::Recv>(
        &mut self,
        group: record::Group<'_, '_, '_, '_>,
        end: usize,
        state: &State<'_, B>,
        buffers: &mut scratch::Buffers,
        payloads: &mut Payloads,
    ) -> Result<(), detail::Plan> {
        let impact = group.try_plan::<OBSERVE, B>(
            end,
            state,
            buffers.streams.shadow(),
            &mut buffers.ranges,
        )?;
        payloads.add_bytes(impact.accepted_bytes)?;
        self.recv += usize::from(impact.stream);
        self.resident += usize::from(impact.resident);
        self.events += usize::from(impact.event);
        self.bytes =
            self.bytes
                .checked_add(impact.flow_control_bytes)
                .ok_or(detail::Plan::Credit {
                    current: self.bytes,
                    additional: impact.flow_control_bytes,
                })?;
        if OBSERVE {
            self.deferred += impact.flow_control_bytes;
        }
        Ok(())
    }
}

pub(super) fn reserve<B: stream::Recv>(
    records: &mut record::Records<'_, '_, '_, '_, '_, '_, '_, '_>,
    state: &mut State<'_, B>,
    buffers: &mut scratch::Buffers,
) -> Result<(usize, credits::Recorded), detail::Plan> {
    records.sort();
    let mut demand = Demand::default();
    let receives = records.receives.as_slice();
    let mut order = receives;
    while let Some(group) = record::Group::take(&mut order, records.frames) {
        let end = receives.len() - order.len();
        if group.has_terminal() {
            demand.try_receive::<true, B>(group, end, state, buffers, &mut records.payloads)?;
        } else {
            demand.try_receive::<false, B>(group, end, state, buffers, &mut records.payloads)?;
        }
    }
    let mut send = 0;
    let mut order = records.sends.as_slice();
    let mut cursor = 0;
    'send: while let Some(group) = record::Group::take(&mut order, records.frames) {
        let id = group.id;
        let Some(impact) = state.plan_send(id, group.has_terminal())? else {
            continue;
        };
        group.admit_stops(impact.key);
        demand.events += usize::from(impact.event);
        send += usize::from(impact.stream);
        if impact.key.is_some() {
            continue;
        }
        while let Some(&index) = receives.get(cursor) {
            let row = records.frames.get(index);
            if row.id.get() > id.get() {
                break;
            }
            let status = match &row.kind {
                Kind::Stream(stream) => &stream.admission,
                _ => &Status::Drop,
            };
            cursor = match status {
                Status::Stream(Some(span)) => usize::from(span.last) + 1,
                _ => cursor + 1,
            };
            if row.id == id {
                if !matches!(status, Status::Drop) {
                    continue 'send;
                }
                break;
            }
        }
        demand.resident += 1;
    }
    detail::Slot::Receive.check(demand.recv, state.receive.map.parts().available())?;
    detail::Slot::Send.check(send, state.transmit.map.vacancy())?;
    detail::Slot::Resident.check(demand.resident, state.resident.available())?;
    let credit = state
        .receive
        .connection_window
        .try_record(demand.bytes, demand.deferred)?;
    Ok((demand.events, credit))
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
            Kind::Stream(stream) if matches!(stream.admission, Status::Transient) => {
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
                let Some(slot) = &mut slots.bind(id, table.receive(id, stream.key)) else {
                    continue;
                };
                slot.observe(
                    stream.offset,
                    stream.payload.record,
                    stream.boundary,
                    &mut recv.connection_window,
                    events,
                );
            }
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
                    let retired = match slots.prepared(id, reset.key, table) {
                        map::Slot::Occupied(slot) => slot.reset(
                            reset.end.get(),
                            reset.code,
                            &mut recv.connection_window,
                            events,
                            ctrl,
                        ),
                        map::Slot::Vacant => {
                            recv.connection_window.advance(reset.end.get());
                            events.reset_orphan(id, reset.code);
                            Some(id)
                        }
                        map::Slot::Unavailable => continue,
                    };
                    state.finish_recv::<true>(free, retired, ctrl);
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
