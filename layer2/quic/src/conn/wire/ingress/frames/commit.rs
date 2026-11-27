use std::{marker, mem, time::Duration};

use crate::conn::wire::ingress::events;
use crate::errors::detail::{self, Diagnostic};
use crate::wire::stream::Direction;
use crate::{conn, proto::param, stream, wire::frame};
use conn::output::recovery;
use conn::stream::state::receive::input;
use conn::wire::ingress::{frames, packet};
use conn::wire::{crypto::chunks, path, scratch};
use events::Observe as _;
use frames::{check, record, sources};
use o3::mem::slice::Ext as _;
use o3::{alloc, depot::capacity};
use path::peer;
use recovery::{ack, delivery, epochs, shift, timer};

#[derive(Clone, Copy)]
pub struct CommitPermit<'commit> {
    brand: marker::PhantomData<fn(&'commit mut ()) -> &'commit mut ()>,
}

pub(super) fn try_process<'id, 'slots, 'd, const DOMAIN: u8, B: stream::Recv, S, E>(
    packet: &mut packet::Packet<'_, 'd, DOMAIN, B>,
    meta: frames::PacketMeta,
    cid: Option<frames::PacketCid<'_>>,
    work: &mut scratch::Buffers,
    body: frame::Body<'_, 'id>,
    mut records: record::Records<'_, '_, 'slots, 'id, '_, '_, '_, '_>,
    build: record::Build<'slots>,
    source: S,
    proof: &mut E,
) -> Result<frames::Disposition, conn::Error>
where
    S: sources::Source<B>,
    E: events::Sink,
{
    let epoch = meta.epoch();
    let now = meta.now;
    if let Some(frame::View::ConnectionClose { code, reason, .. }) =
        build.close.and_then(|index| records.get(index).control())
    {
        let (conn, _) = packet.state();
        check::validate(
            &conn.streams.state,
            records.as_slice(),
            epoch.bind(&conn.egress.recovery.spaces).next_pn,
            cid.as_ref(),
        )?;
        let reason = body
            .resolve(reason.clone())
            .map_err(conn::Error::FrameBody)?;
        packet.drain(now, *code, reason)?;
        return Ok(frames::Disposition::Drop);
    }
    let (conn, past) = packet.state();
    let conn::Machine {
        egress,
        control: ctrl,
        handshake: hs,
        path,
        streams,
        receive: rx,
        peer,
        ..
    } = &mut *conn;
    let queue = &mut streams.events;
    let state = &mut streams.state;
    let local = peer.local;
    records.sort();
    let mut bytes = build.bytes;
    let mut evcap = 0;
    let credit = match 'reserve: {
        let mut recv_n = 0;
        let mut send_n = 0;
        let mut resident = 0;
        let mut credit = 0_u64;
        let mut order = records.receives.as_slice();
        while let Some(first) = order.first() {
            let id = records.frames.get(*first).id();
            let (indices, rest) = order.split_while(|index| records.frames.get(*index).id() == id);
            let impact = match state.plan_receive(
                record::Group {
                    id,
                    indices,
                    frames: records.frames,
                },
                &mut work.segments,
                &mut work.parts,
            ) {
                Ok(impact) => impact,
                Err(error) => break 'reserve Err(detail::Plan::from(error)),
            };
            bytes = match record::Build::try_bytes(bytes, impact.accepted_bytes) {
                Ok(bytes) => bytes,
                Err(error) => break 'reserve Err(error),
            };
            recv_n += impact.stream_slots;
            resident += usize::from(impact.stream_slots != 0 && state.resident.key(id).is_none());
            evcap += impact.event_slots;
            credit = match credit.checked_add(impact.flow_control_bytes) {
                Some(credit) => credit,
                None => {
                    break 'reserve Err(detail::Plan::Credit {
                        current: credit,
                        additional: impact.flow_control_bytes,
                    });
                }
            };
            order = rest;
        }
        let mut order = records.sends.as_slice();
        let mut receives = records.receives.as_slice();
        while let Some(first) = order.first() {
            let id = records.frames.get(*first).id();
            let (indices, rest) = order.split_while(|index| records.frames.get(*index).id() == id);
            let mut group = record::SendGroup {
                id,
                indices,
                frames: records.frames,
                receives: &mut receives,
            };
            let slots = if group.has_stop() {
                let impact = match state.plan_stop(id) {
                    Ok(impact) => impact,
                    Err(error) => break 'reserve Err(detail::Plan::from(error)),
                };
                if impact.active {
                    group.admit_stops(impact.key);
                }
                evcap += impact.event_slots;
                impact.stream_slots
            } else {
                match state.plan_credit(id) {
                    Ok(slots) => slots,
                    Err(error) => break 'reserve Err(detail::Plan::from(error)),
                }
            };
            send_n += slots;
            if slots != 0 && state.resident.key(id).is_none() {
                resident += usize::from(group.receive().is_none());
            }
            order = rest;
        }
        if let Err(error) = detail::Plan::try_capacity(
            detail::Slot::Receive,
            recv_n,
            state.receive.map.parts().available(),
        ) {
            break 'reserve Err(error);
        }
        if let Err(error) = detail::Plan::try_capacity(
            detail::Slot::Send,
            send_n,
            state.transmit.map().view().vacancy(),
        ) {
            break 'reserve Err(error);
        }
        if let Err(error) =
            detail::Plan::try_capacity(detail::Slot::Resident, resident, state.resident.available())
        {
            break 'reserve Err(error);
        }
        state
            .receive
            .connection_window
            .try_record(credit)
            .map_err(detail::Plan::from)
    } {
        Ok(credit) => credit,
        Err(error) => {
            let code = error.close_code();
            if let Some(observer) = proof.observer() {
                observer.observe(&Diagnostic::Plan(error));
            }
            return code.map_or(Ok(frames::Disposition::Drop), Err);
        }
    };
    let mut crypto = match records.try_crypto(&mut rx.crypto, epoch, &body, &mut work.crypto) {
        Ok(crypto) => crypto,
        Err(chunks::Failure::Connection(error)) => return Err(error),
        Err(chunks::Failure::Allocation(alloc::Exhausted)) => {
            return Ok(frames::Disposition::Drop);
        }
    };
    let token: CommitPermit<'id> = CommitPermit {
        brand: marker::PhantomData,
    };
    let mut discard = false;
    let mut done = frames::CommitState::new(egress.lifecycle.state);
    let mut path_effects = conn::Effects::none();
    let result: Result<_, conn::Error> = 'apply: {
        let frames = records.as_slice();
        if let Err(error) = check::validate(
            state,
            frames,
            epoch.bind(&egress.recovery.spaces).next_pn,
            cid.as_ref(),
        ) {
            break 'apply Err(error);
        }
        let mut matched = false;
        let mut non_probing = false;
        let mut needs_reply = false;
        for record in frames.iter() {
            match record.control() {
                Some(frame::View::PathChallenge { .. }) => needs_reply = true,
                Some(frame::View::PathResponse { data }) => {
                    // A valid response belongs to its outstanding challenge,
                    // independently of this packet's source or route capacity.
                    path_effects.insert(conn::Effects::TRANSMIT);
                    path_effects.project(conn::DeadlineMode::Exact);
                    match path.try_respond(*data, now, ctrl) {
                        Ok(path::probe::Completion::Unmatched) => {}
                        Ok(path::probe::Completion::Accepted { .. }) => matched = true,
                        Err(
                            capacity::Reason::Full
                            | capacity::Reason::Allocation(
                                alloc::Error::Exhausted | alloc::Error::Overflow,
                            ),
                        ) => break 'apply Ok(frames::Disposition::Drop),
                    }
                }
                Some(frame::View::Padding | frame::View::NewConnectionId { .. }) => {}
                _ => non_probing = true,
            }
        }
        let non_probing = meta.kind() == frames::PacketKind::ONE_RTT && non_probing;
        let intent = non_probing.then(|| path.intent(meta.number())).flatten();
        let mut route = None;
        if let Some(cid) = cid.as_ref() {
            let admission = if matched && intent.is_none() {
                if needs_reply {
                    Some(path::Admission::Respond)
                } else {
                    non_probing.then_some(path::Admission::Preserve)
                }
            } else {
                Some(path::Admission::Validate)
            };
            if let Some(admission) = admission {
                let (admitted, effects) = path
                    .try_admit(ctrl, now, cid.pto, admission, needs_reply)
                    .into_parts();
                path_effects.merge(effects);
                route = match admitted {
                    Ok(route) => route,
                    Err(error) => break 'apply Err(conn::Error::Path(error)),
                };
            }
        }
        if let Some(intent) = intent {
            path.observe(intent);
        }
        let Ok(mut events) = queue.try_reserve(evcap) else {
            break 'apply Ok(frames::Disposition::Drop);
        };
        let backing = match source.prepare(bytes, &mut records, body, work, state, token) {
            Ok(store) => store,
            Err(error) => {
                if let Some(observer) = proof.observer() {
                    observer.observe(&Diagnostic::Preparation(error));
                }
                break 'apply Ok(frames::Disposition::Drop);
            }
        };
        let segs = &mut work.segments;
        let parts = &mut work.parts;
        let frames = records.as_slice();
        let (single, many) = match sources::try_datagram(&records, body, &backing) {
            Ok(dgrams) => dgrams,
            Err(error) => {
                if let Some(observer) = proof.observer() {
                    observer.observe(&Diagnostic::Datagram(error));
                }
                break 'apply Ok(frames::Disposition::Drop);
            }
        };
        let count = usize::from(single.is_some()) + many.len();
        if let Err(error) = rx.datagrams.try_reserve(count) {
            if let Some(observer) = proof.observer() {
                observer.observe(&Diagnostic::Datagram(detail::Unavailable::Queue {
                    error,
                    requested: count,
                }));
            }
            break 'apply Ok(frames::Disposition::Drop);
        }
        let mut dgrams = single.into_iter().chain(many);
        let updated = {
            use conn::stream::State;
            let State {
                resident, receive, ..
            } = &mut *state;
            receive.map.receive(
                resident,
                &mut work.streams,
                &records,
                body,
                &backing,
                segs,
                parts,
                &token,
                &mut events,
            )
        };
        match updated {
            Ok(()) => {}
            Err(error) => {
                if let Some(observer) = proof.observer() {
                    observer.observe(&Diagnostic::Streams(error));
                }
                break 'apply Ok(frames::Disposition::Drop);
            }
        }
        state.receive.connection_window.record(token, credit);
        done.applied(frames, evcap != 0 || dgrams.size_hint().0 != 0);
        if needs_reply {
            for record in frames {
                if let Some(frame::View::PathChallenge { data }) = record.control()
                    && !ctrl.queue_reply(*data, route)
                {
                    break 'apply Ok(frames::Disposition::Drop);
                }
            }
        }
        for control in records.controls() {
            match control {
                record::Control::Crypto(step) => {
                    let kind = step.step.kind;
                    let chunks::Cursor { next, parts } = crypto.borrow();
                    match kind {
                        chunks::Kind::Ignore => {}
                        chunks::Kind::Direct { start, len }
                        | chunks::Kind::Reset { start, len } => {
                            if len != 0 {
                                let Some(end) = start.checked_add(len as usize) else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                let Some(msg) = body.as_ref().get(start..end) else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                if let Err(error) = hs.read(
                                    epoch,
                                    msg,
                                    egress,
                                    ctrl,
                                    path,
                                    state,
                                    events.events(),
                                    &mut peer.transport_params,
                                    local,
                                    &mut done,
                                    proof,
                                    now,
                                ) {
                                    break 'apply Err(error);
                                }
                                let Some(end) = next.checked_add(len as u64) else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                *next = end;
                            }
                            if matches!(kind, chunks::Kind::Reset { .. }) {
                                let Some(parts) = parts else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                parts.reset(*next);
                            }
                        }
                        chunks::Kind::Buffered {
                            start,
                            insert,
                            drain,
                            reset,
                        } => {
                            let Some(parts) = parts else {
                                break 'apply Err(conn::Error::CryptoBufferExceeded);
                            };
                            if let Err(error) = parts.apply(insert, start, body.as_ref()) {
                                break 'apply Err(error);
                            }
                            if let Some(span) = drain {
                                let Some(msg) = parts.bytes(span) else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                if let Err(error) = hs.read(
                                    epoch,
                                    msg,
                                    egress,
                                    ctrl,
                                    path,
                                    state,
                                    events.events(),
                                    &mut peer.transport_params,
                                    local,
                                    &mut done,
                                    proof,
                                    now,
                                ) {
                                    break 'apply Err(error);
                                }
                                let Some(consumed) = span.end().checked_sub(span.start()) else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                let Some(end) = next.checked_add(consumed as u64) else {
                                    break 'apply Err(conn::Error::CryptoBufferExceeded);
                                };
                                *next = end;
                                if let Err(error) = parts.consume(span) {
                                    break 'apply Err(error);
                                }
                            }
                            if reset {
                                parts.reset(*next);
                            }
                        }
                    }
                }
                record::Control::Frame(parsed) => match parsed {
                    frame::View::Ack {
                        delay,
                        additional_ranges: ranges,
                        ..
                    } => {
                        let ranges = ranges.resolve(&body);
                        let last = ranges.largest();
                        let space = epoch.bind_mut(&mut egress.recovery.spaces);
                        let advanced = space.largest_acked.is_none_or(|prior| last > prior);
                        if advanced {
                            space.largest_acked = Some(last);
                        }
                        if epoch == conn::Epoch::Application {
                            hs.keys.acknowledge(last, now);
                        }
                        let wait = if epoch == conn::Epoch::Application
                            && egress.lifecycle.handshake_confirmed
                        {
                            let shift = match &peer.transport_params {
                                Some(params) => params.timing().ack_exponent(),
                                None => param::DEFAULT_ACK_DELAY_EXPONENT,
                            };
                            let max = egress.recovery.peer_max_ack_delay;
                            let delay = match delay.get().checked_mul(1_u64 << shift) {
                                Some(delay) => Duration::from_micros(delay),
                                None => max,
                            };
                            delay.min(max)
                        } else {
                            Duration::ZERO
                        };
                        done.recovery_deadline_changed = true;
                        if let Err(error) = ack::try_apply(
                            egress,
                            delivery::Delivery::new(ctrl, hs, state, events.events()),
                            epoch,
                            ack::Receipt {
                                delay: wait,
                                ranges,
                                advanced,
                            },
                            now,
                            proof,
                        ) {
                            break 'apply Err(error);
                        }
                    }
                    frame::View::HandshakeDone => {
                        egress.lifecycle.handshake_confirmed = true;
                        epochs::Transition::new(egress, hs).discard(conn::Epoch::Initial);
                        epochs::Transition::new(egress, hs).discard(conn::Epoch::Handshake);
                        past.confirm();
                        discard = true;
                        done.recovery_deadline_requires_exact = true;
                        if let Err(error) = timer::Timer::try_update(egress, &hs.keys, local, now) {
                            break 'apply Err(error.into());
                        }
                    }
                    frame::View::NewToken { token, .. } => {
                        let Ok(token) = body.resolve(token.clone()) else {
                            break 'apply Ok(frames::Disposition::Drop);
                        };
                        hs.peer.store_token(
                            token,
                            path.ingress().peer().map(crate::proto::path::Peer::addr),
                        );
                    }
                    frame::View::ConnectionClose { .. } => {
                        break 'apply Ok(frames::Disposition::Drop);
                    }
                    frame::View::NewConnectionId { notice, retire } => {
                        match path.accept(notice.clone(), *retire, ctrl) {
                            Ok(path::Migration::Committed) => done.path_migrated = true,
                            Ok(path::Migration::Pending) => {}
                            Err(peer::Error::Capacity(error)) => {
                                if let Some(observer) = proof.observer() {
                                    observer.observe(&Diagnostic::Peer(error));
                                }
                                break 'apply Ok(frames::Disposition::Drop);
                            }
                            Err(peer::Error::Connection(error)) => break 'apply Err(error),
                        }
                    }
                    frame::View::RetireConnectionId {
                        sequence_number: seq,
                    } => {
                        let Some(route) = cid else {
                            break 'apply Ok(frames::Disposition::Drop);
                        };
                        let issued = match path.local.retire(*seq, route.routed, route.bytes, ctrl)
                        {
                            Ok(issued) => issued,
                            Err(error) => break 'apply Err(error),
                        };
                        egress.derived.advertise(issued);
                    }
                    frame::View::PathChallenge { .. } => {}
                    frame::View::MaxData { maximum_data: max } => {
                        if state.transmit.peer.data_credit.raise(*max, ctrl) {
                            state.transmit.wake_data();
                        }
                    }
                    frame::View::MaxStreamData {
                        stream_id: id,
                        maximum_stream_data: max,
                    } => {
                        state.open_peer(*id);
                        if let Err(error) =
                            state.try_credit(*id, *max, peer.transport_params.as_ref(), ctrl)
                        {
                            if let Some(observer) = proof.observer() {
                                observer.observe(&Diagnostic::Send { id: *id, error });
                            }
                            break 'apply Ok(frames::Disposition::Drop);
                        }
                    }
                    frame::View::StreamDataBlocked { stream_id: id, .. } => {
                        state.open_peer(*id);
                    }
                    frame::View::MaxStreams {
                        direction: dir,
                        max_streams: max,
                    } => {
                        let max = max.get();
                        let opened = *dir.bind(&state.local_initiated.opened);
                        let limit = match dir {
                            Direction::Bidi => &mut state.local_initiated.peer_max[0],
                            Direction::Uni => &mut state.local_initiated.peer_max[1],
                        };
                        if max > *limit {
                            let blocked = *limit < opened;
                            *limit = max;
                            if blocked {
                                state.transmit.wake_streams(*dir);
                            }
                            if matches!(dir, Direction::Bidi) {
                                state.receive.map.wake();
                            }
                        }
                    }
                    frame::View::PathResponse { .. } => {}
                    frame::View::Crypto { .. }
                    | frame::View::Padding
                    | frame::View::Ping
                    | frame::View::Datagram { .. }
                    | frame::View::DatagramLen { .. }
                    | frame::View::Stream { .. }
                    | frame::View::ResetStream { .. }
                    | frame::View::StopSending { .. }
                    | frame::View::DataBlocked { .. }
                    | frame::View::StreamsBlocked { .. } => {}
                },
            }
        }
        for op in records
            .as_slice()
            .iter()
            .map(record::FrameRecord::operation)
        {
            match op {
                record::Operation::Drop => {}
                record::Operation::Datagram => {
                    let Some(bytes) = dgrams.next() else {
                        break 'apply Ok(frames::Disposition::Drop);
                    };
                    rx.datagrams.push_back(bytes);
                }
                record::Operation::Stream { id } => {
                    state.open_peer(id);
                }
                record::Operation::StreamTransient {
                    key,
                    id,
                    offset,
                    plan,
                    boundary,
                } => {
                    state.open_peer(id);
                    state.commit_seen(
                        &token,
                        input::Input::new(key, id, offset, plan, boundary),
                        &mut events,
                    );
                }
                record::Operation::Reset(reset) => {
                    state.open_peer(reset.id);
                    state.commit_reset(reset, ctrl, &mut events);
                }
                record::Operation::Stop {
                    key,
                    id,
                    error_code: code,
                } => {
                    if let Err(error) = state.try_stop(
                        key,
                        id,
                        code,
                        peer.transport_params.as_ref(),
                        ctrl,
                        &mut events,
                        proof,
                    ) {
                        if let Some(observer) = proof.observer() {
                            observer.observe(&Diagnostic::Send { id, error });
                        }
                        break 'apply Ok(frames::Disposition::Drop);
                    }
                }
            }
        }
        Ok(frames::Disposition::Commit)
    };
    // A committed CID/address transaction keeps its recovery effects even
    // if a later frame fails. Preserve the packet's first error.
    let settlement = 'settle: {
        if !result
            .as_ref()
            .err()
            .is_some_and(|error| error.close_code().is_some())
        {
            match path.try_migrate(ctrl) {
                Ok(path::Migration::Committed) => done.path_migrated = true,
                Ok(path::Migration::Pending) => {}
                Err(reason) => break 'settle Err(conn::Error::Path(path::Error::Peer(reason))),
            }
        }
        if done.path_migrated
            && let Err(error) =
                shift::try_commit(egress, delivery::Delivery::new(ctrl, hs, state, queue), now)
        {
            break 'settle Err(error.into());
        }
        Ok(())
    };
    if discard {
        rx.crypto.discard(conn::Epoch::Initial);
        rx.crypto.discard(conn::Epoch::Handshake);
    }
    let mut effects = done.finish(egress.lifecycle.state);
    effects.merge(path_effects);
    packet.record(effects);
    let result = result?;
    settlement?;
    Ok(result)
}

const _: () = assert!(mem::size_of::<CommitPermit<'_>>() == 0);
const _: () = assert!(!mem::needs_drop::<CommitPermit<'_>>());
const _: () = assert!(usize::BITS <= u64::BITS);
