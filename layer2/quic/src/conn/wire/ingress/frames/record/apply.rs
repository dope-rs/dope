use crate::conn::{
    output::{journals::table::ack, recovery::epochs},
    wire::{
        ingress::{
            events,
            frames::{self, record},
        },
        path::{self, address::Admission, peer, probe},
        scratch,
    },
};
use crate::errors::detail::Diagnostic;
use crate::proto::{path::Peer, recovery::RttTracker};
use crate::wire::stream::Direction;
use crate::{conn, stream};
use o3::{alloc, depot::capacity};
use record::{Kind, check, records::sealed::datagrams, sources, spaces, streams};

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
    buffers: &mut scratch::Buffers,
    meta: frames::PacketMeta,
    cid: Option<frames::PacketCid<'_>>,
    source: S,
    observer: &mut events::Datagram<'_, J, F, E>,
) -> Result<frames::Disposition, conn::Error> {
    let epoch = meta.epoch();
    let now = meta.now;
    let conn::Machine {
        protocol,
        streams,
        receive: rx,
        peer,
        ..
    } = conn;
    let local = peer.local;
    let queue = &mut streams.events;
    let state = &mut streams.state;
    let (evcap, credit) = match streams::reserve(records, state, buffers) {
        Ok(plan) => plan,
        Err(error) => return record::reject(error, observer),
    };
    let mut crypto = match records.try_crypto(&mut rx.crypto, epoch, &mut buffers.crypto) {
        Ok(crypto) => crypto,
        Err(spaces::Failure::Connection(error)) => return Err(error),
        Err(spaces::Failure::Allocation(alloc::Exhausted)) => {
            return Ok(frames::Disposition::Drop);
        }
    };
    let phase = protocol.egress.lifecycle.state;
    let mut migrated = false;
    let mut clear_hs = false;
    let result: Result<_, conn::Error> = 'apply: {
        let conn::Protocol {
            egress,
            control: ctrl,
            path,
            ..
        } = &mut *protocol;
        let frames = records.as_slice();
        let plan = match check::validate(
            state,
            frames,
            epoch.bind(&egress.recovery.spaces).next_pn,
            cid.as_ref(),
        ) {
            Ok(plan) => plan,
            Err(error) => break 'apply Err(error),
        };
        let mut matched = false;
        let reply = plan.reply;
        if let Some(first) = plan.response {
            for record in &frames[first..] {
                if let Kind::PathResponse { data } = &record.kind {
                    peer.reconcile.insert(conn::Effects::TRANSMIT);
                    peer.reconcile.project(conn::DeadlineMode::Exact);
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
            }
        }
        let ordinary = meta.kind() == frames::PacketKind::ONE_RTT && plan.ordinary;
        let intent = ordinary
            .then(|| path.address.intent(meta.number()))
            .flatten();
        let mut route = None;
        if let Some(cid) = cid.as_ref() {
            let admit = if matched && intent.is_none() {
                if reply {
                    Some(Admission::Respond)
                } else {
                    ordinary.then_some(Admission::Preserve)
                }
            } else {
                Some(Admission::Validate { reply })
            };
            if let Some(admit) = admit {
                route = match admit.try_apply(path, ctrl, now, cid.pto, &mut peer.reconcile) {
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
        let backing = match source.prepare(records, &buffers.ranges) {
            Ok(store) => store,
            Err(error) => {
                observer.diagnostic(&Diagnostic::Preparation(error));
                break 'apply Ok(frames::Disposition::Drop);
            }
        };
        let frames = records.as_slice();
        let dgrams = match datagrams(records, &backing, &mut rx.datagrams) {
            Ok(prepared) => prepared,
            Err(error) => {
                observer.diagnostic(&Diagnostic::Datagram(error));
                break 'apply Ok(frames::Disposition::Drop);
            }
        };
        if let Err(error) =
            buffers
                .streams
                .receive(state, records, &backing, &buffers.ranges, &mut events)
        {
            observer.diagnostic(&Diagnostic::Streams(error));
            break 'apply Ok(frames::Disposition::Drop);
        }
        state.receive.connection_window.record(credit);
        if !frames.is_empty() {
            peer.reconcile.insert(conn::Effects::OUTPUT);
        }
        if evcap != 0 || records.payloads.datagrams != 0 {
            peer.reconcile.insert(conn::Effects::NOTIFY);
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
            let conn::Protocol {
                egress,
                control: ctrl,
                handshake: hs,
                path,
            } = &mut *protocol;
            let id = record.id;
            match &record.kind {
                Kind::Crypto(record) => {
                    if let Err(error) = crypto.read(record, protocol, &meta, state, peer, observer)
                    {
                        break 'apply Err(error);
                    }
                }
                Kind::Ack(record) => {
                    if let Err(error) = ack::apply(
                        record,
                        protocol,
                        state,
                        events.events(),
                        peer,
                        &meta,
                        &mut observer.delivery,
                    ) {
                        break 'apply Err(error);
                    }
                }
                Kind::HandshakeDone => {
                    egress.lifecycle.handshake_confirmed = true;
                    epochs::discard(egress, hs, conn::Epoch::Initial);
                    epochs::discard(egress, hs, conn::Epoch::Handshake);
                    clear_hs = true;
                    peer.reconcile.project(conn::DeadlineMode::Exact);
                    if let Err(error) = egress.try_update(&hs.keys, local, now) {
                        break 'apply Err(error.into());
                    }
                }
                Kind::NewToken(token) => {
                    if let Err(error) = hs
                        .peer
                        .try_store(token, path.ingress().peer().map(Peer::addr))
                    {
                        observer.diagnostic(&Diagnostic::AddressToken {
                            length: token.len(),
                            error,
                        });
                    }
                }
                Kind::ConnectionClose { .. } => {
                    break 'apply Ok(frames::Disposition::Drop);
                }
                Kind::NewConnectionId { notice, retire } => {
                    match path.accept(notice.clone().into_owned(), *retire, ctrl) {
                        Ok(path::Migration::Committed) => {
                            migrated = true;
                            peer.reconcile.insert(conn::Effects::PATH);
                        }
                        Ok(path::Migration::Pending) => {}
                        Err(peer::Error::Capacity(error)) => {
                            observer.diagnostic(&Diagnostic::Peer(error));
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
                        observer.diagnostic(&Diagnostic::Send { id, error });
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
        if records.receives.as_slice().is_empty()
            && records.sends.as_slice().is_empty()
            && records.payloads.datagrams == 0
        {
            break 'apply Ok(frames::Disposition::Commit);
        }
        Ok(streams::deliver(
            records.as_slice(),
            state,
            &mut protocol.control,
            &mut events,
            dgrams,
            peer,
            observer,
        ))
    };
    let conn::Protocol {
        egress,
        control: ctrl,
        handshake: hs,
        path,
    } = protocol;
    let settled = 'settle: {
        if !result
            .as_ref()
            .err()
            .is_some_and(|error| error.close_code().is_some())
        {
            match path.try_migrate(ctrl) {
                Ok(path::Migration::Committed) => {
                    migrated = true;
                    peer.reconcile.insert(conn::Effects::PATH);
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
            egress.cc.restart_path(path.ingress().peer());
            egress.activity.peer_address_validated = true;
            if let Err(error) = egress.try_update(&hs.keys, local, now) {
                break 'settle Err(error.into());
            }
        }
        Ok(())
    };
    if clear_hs {
        rx.crypto.discard(conn::Epoch::Initial);
        rx.crypto.discard(conn::Epoch::Handshake);
        rx.packet_numbers.discard(conn::Epoch::Initial);
        rx.packet_numbers.discard(conn::Epoch::Handshake);
    }
    if phase != egress.lifecycle.state {
        peer.reconcile.insert(conn::Effects::LIFECYCLE);
    }
    let result = result?;
    settled?;
    Ok(result)
}
