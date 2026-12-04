use crate::conn::{
    output::{journals::table, recovery::epochs},
    wire::{
        ingress::{
            events,
            frames::{self, record},
        },
        path::{self, peer, probe},
        scratch,
    },
};
use crate::errors::detail::Diagnostic;
use crate::proto::{param, path::Peer, recovery::RttTracker};
use crate::wire::{frame::body, stream::Direction};
use crate::{conn, stream};
use o3::{alloc, depot::capacity};
use events::Packet;
use record::{Kind, build::Build, check, sources, spaces, streams};
use std::time::Duration;

pub(super) fn packet<
    'slots,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    S: sources::Source<B>,
    J: Copy,
    F: Copy,
    E: events::Sink<J, F>,
>(
    conn: &mut conn::Machine<'_, DOMAIN, B, TRACKED>,
    records: &mut record::Records<'_, '_, 'slots, '_, '_, '_, '_, '_>,
    build: &mut Build<'slots>,
    buffers: &mut scratch::Buffers,
    meta: frames::PacketMeta,
    cid: Option<frames::PacketCid<'_>>,
    source: S,
    pending: &mut conn::Effects<TRACKED>,
    pruned: &mut epochs::Discarded,
    hooks: &mut E,
    identity: J,
    from: F,
    wire_len: usize,
) -> Result<frames::Disposition, conn::Error> {
    let epoch = meta.epoch();
    let now = meta.now;
    let body = records.body();
    let conn::Machine {
        egress,
        control: ctrl,
        handshake: hs,
        path,
        streams,
        receive: rx,
        peer,
        ..
    } = conn;
    let local = peer.local;
    let queue = &mut streams.events;
    let state = &mut streams.state;
    let (evcap, credit) = match streams::reserve(records, state, buffers, build) {
        Ok(plan) => plan,
        Err(error) => return record::reject(error, hooks, from, wire_len),
    };
    let mut crypto = match records.try_crypto(&mut rx.crypto, epoch, &mut buffers.crypto) {
        Ok(crypto) => crypto,
        Err(spaces::Failure::Connection(error)) => return Err(error),
        Err(spaces::Failure::Allocation(alloc::Exhausted)) => {
            return Ok(frames::Disposition::Drop);
        }
    };
    let phase = egress.lifecycle.state;
    let mut migrated = false;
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
        let mut ordinary = false;
        let mut reply = false;
        for record in frames.iter() {
            match &record.kind {
                Kind::PathChallenge { .. } => reply = true,
                Kind::PathResponse { data } => {
                    pending.insert(conn::Effects::TRANSMIT);
                    pending.project(conn::DeadlineMode::Exact);
                    match path.try_respond(*data, now, ctrl) {
                        Ok(probe::Completion::Unmatched) => {}
                        Ok(probe::Completion::Accepted { .. }) => matched = true,
                        Err(
                            capacity::Reason::Full
                            | capacity::Reason::Allocation(
                                alloc::Error::Exhausted | alloc::Error::Overflow,
                            ),
                        ) => break 'apply Ok(frames::Disposition::Drop),
                    }
                }
                Kind::NewConnectionId { .. } => {}
                _ => ordinary = true,
            }
        }
        let ordinary = meta.kind() == frames::PacketKind::ONE_RTT && ordinary;
        let intent = ordinary
            .then(|| path.address.intent(meta.number()))
            .flatten();
        let mut route = None;
        if let Some(cid) = cid.as_ref() {
            let admit = if matched && intent.is_none() {
                if reply {
                    Some(path::Admission::Respond)
                } else {
                    ordinary.then_some(path::Admission::Preserve)
                }
            } else {
                Some(path::Admission::Validate)
            };
            if let Some(admit) = admit {
                route = match path.try_admit(ctrl, now, cid.pto, admit, reply, pending) {
                    Ok(route) => route,
                    Err(error) => break 'apply Err(conn::Error::Path(error)),
                };
            }
        }
        if let Some(intent) = intent {
            path.address.observe(intent);
        }
        let Ok(mut events) = queue.try_reserve(evcap) else {
            break 'apply Ok(frames::Disposition::Drop);
        };
        let backing = match source.prepare(build.bytes, records, buffers, state) {
            Ok(store) => store,
            Err(error) => {
                if let Some(sink) = hooks.packets() {
                    sink.packet(from, wire_len, &Diagnostic::Preparation(error));
                }
                break 'apply Ok(frames::Disposition::Drop);
            }
        };
        let frames = records.as_slice();
        let (single, many) = match build.prepare(records, &backing, &mut rx.datagrams) {
            Ok(prepared) => prepared,
            Err(error) => {
                if let Some(sink) = hooks.packets() {
                    sink.packet(from, wire_len, &Diagnostic::Datagram(error));
                }
                break 'apply Ok(frames::Disposition::Drop);
            }
        };
        let dgrams = single.into_iter().chain(many);
        if let Err(error) = buffers.streams.receive(
            &mut state.receive.map,
            &mut state.resident,
            records,
            &backing,
            &mut buffers.segments,
            &mut buffers.parts,
            &mut events,
        ) {
            if let Some(sink) = hooks.packets() {
                sink.packet(from, wire_len, &Diagnostic::Streams(error));
            }
            break 'apply Ok(frames::Disposition::Drop);
        }
        state.receive.connection_window.record(credit);
        if !frames.is_empty() {
            pending.insert(conn::Effects::OUTPUT);
        }
        if evcap != 0 || dgrams.size_hint().0 != 0 {
            pending.insert(conn::Effects::NOTIFY);
        }
        if reply {
            for record in frames {
                if let Kind::PathChallenge { data } = &record.kind
                    && ctrl.probe.try_reply(*data, route).is_err()
                {
                    break 'apply Ok(frames::Disposition::Drop);
                }
            }
        }
        for record in records.as_slice() {
            let id = record.id;
            match &record.kind {
                Kind::Crypto(record) => {
                    if let Err(error) = crypto.read(
                        &record.step,
                        body,
                        hs,
                        epoch,
                        now,
                        egress,
                        ctrl,
                        path,
                        state,
                        peer,
                        pending,
                        hooks,
                        identity,
                        from,
                    ) {
                        break 'apply Err(error);
                    }
                }
                Kind::Ack { delay, ranges } => {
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
                    pending.project(conn::DeadlineMode::Earlier);
                    if let Err(error) = table::try_ack(
                        egress,
                        ctrl,
                        hs,
                        state,
                        events.events(),
                        pending,
                        epoch,
                        wait,
                        ranges,
                        now,
                        advanced,
                        hooks,
                        identity,
                    ) {
                        break 'apply Err(error);
                    }
                }
                Kind::HandshakeDone => {
                    egress.lifecycle.handshake_confirmed = true;
                    epochs::discard(egress, hs, conn::Epoch::Initial);
                    epochs::discard(egress, hs, conn::Epoch::Handshake);
                    pruned.confirm();
                    pending.project(conn::DeadlineMode::Exact);
                    if let Err(error) = egress.try_update(&hs.keys, local, now) {
                        break 'apply Err(error.into());
                    }
                }
                Kind::NewToken { token, .. } => {
                    let Ok(token) = body::resolve(body, token.clone()) else {
                        break 'apply Ok(frames::Disposition::Drop);
                    };
                    hs.peer
                        .store_token(token, path.ingress().peer().map(Peer::addr));
                }
                Kind::ConnectionClose { .. } => {
                    break 'apply Ok(frames::Disposition::Drop);
                }
                Kind::NewConnectionId { notice, retire } => {
                    match path.accept(notice.clone().into_owned(), *retire, ctrl) {
                        Ok(path::Migration::Committed) => {
                            migrated = true;
                            pending.insert(conn::Effects::PATH);
                        }
                        Ok(path::Migration::Pending) => {}
                        Err(peer::Error::Capacity(error)) => {
                            if let Some(sink) = hooks.packets() {
                                sink.packet(from, wire_len, &Diagnostic::Peer(error));
                            }
                            break 'apply Ok(frames::Disposition::Drop);
                        }
                        Err(peer::Error::Connection(error)) => {
                            break 'apply Err(error);
                        }
                    }
                }
                Kind::RetireConnectionId { number: seq } => {
                    let Some(route) = cid else {
                        break 'apply Ok(frames::Disposition::Drop);
                    };
                    if let Err(error) = path.local.retire(
                        *seq,
                        route.routed,
                        route.bytes,
                        ctrl,
                        &mut egress.derived,
                    ) {
                        break 'apply Err(error);
                    }
                }
                Kind::PathChallenge { .. } => {}
                Kind::MaxData { limit: max } => {
                    let credit = &mut state.transmit.peer.data_credit;
                    if *max > credit.limit() {
                        credit.replace(*max, ctrl);
                        state.transmit.wake_data();
                    }
                }
                Kind::MaxStreamData { limit: max } => {
                    state.open_peer(id);
                    if let Err(error) =
                        state.try_credit(id, *max, peer.transport_params.as_ref(), ctrl)
                    {
                        if let Some(sink) = hooks.packets() {
                            sink.packet(from, wire_len, &Diagnostic::Send { id, error });
                        }
                        break 'apply Ok(frames::Disposition::Drop);
                    }
                }
                Kind::StreamDataBlocked => {
                    state.open_peer(id);
                }
                Kind::MaxStreams {
                    direction: dir,
                    count: max,
                } => {
                    let max = max.get();
                    let opened = *dir.bind(&state.local_initiated.opened);
                    let limit = dir.bind_mut(&mut state.local_initiated.peer_max);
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
                Kind::PathResponse { .. } => {}
                Kind::Ping
                | Kind::Datagram(_)
                | Kind::Stream(_)
                | Kind::Reset(_)
                | Kind::Stop(_) => {}
            }
        }
        Ok(streams::deliver(
            records.as_slice(),
            state,
            ctrl,
            &mut events,
            &mut rx.datagrams,
            dgrams,
            peer.transport_params.as_ref(),
            pending,
            hooks,
            identity,
            from,
            wire_len,
        ))
    };
    let settled = 'settle: {
        if !result
            .as_ref()
            .err()
            .is_some_and(|error| error.close_code().is_some())
        {
            match path.try_migrate(ctrl) {
                Ok(path::Migration::Committed) => {
                    migrated = true;
                    pending.insert(conn::Effects::PATH);
                }
                Ok(path::Migration::Pending) => {}
                Err(reason) => {
                    break 'settle Err(conn::Error::Path(path::Error::Peer(reason)));
                }
            }
        }
        if migrated {
            let epoch = conn::Epoch::Application;
            egress
                .recovery
                .packet_journals
                .requeue::<false, DOMAIN, B>(ctrl, hs, state);
            egress.recovery.probe.count.reset();
            egress.recovery.probe.allowance.clear();
            egress.recovery.probe.epoch = None;
            *epoch.bind_mut(&mut egress.recovery.streaks) = Default::default();
            egress.recovery.rtt = RttTracker::default();
            egress.cc.restart_path();
            egress.activity.peer_address_validated = true;
            if let Err(error) = egress.try_update(&hs.keys, local, now) {
                break 'settle Err(error.into());
            }
        }
        Ok(())
    };
    if matches!(*pruned, epochs::Discarded::Handshake) {
        rx.crypto.discard(conn::Epoch::Initial);
        rx.crypto.discard(conn::Epoch::Handshake);
    }
    if phase != egress.lifecycle.state {
        pending.insert(conn::Effects::LIFECYCLE);
    }
    let result = result?;
    settled?;
    Ok(result)
}
