use crate::conn::{
    output::recovery::epochs,
    wire::ingress::{
        events,
        frames::{self, record},
    },
};
use crate::proto::recovery::numbers;
use crate::wire::{
    frame::{body, close},
    stream::Initiator,
};
use crate::{conn, stream};
use record::{Kind, apply, build::Build, check, sources};
use std::mem;

pub(in crate::conn::wire::ingress) fn process<
    'd,
    const DOMAIN: u8,
    B: stream::Recv,
    const TRACKED: usize,
    S,
    J: Copy,
    F: Copy,
    E,
>(
    input: &mut conn::Machine<'d, DOMAIN, B, TRACKED>,
    scratch: &mut conn::Workspace,
    meta: frames::PacketMeta,
    cid: Option<frames::PacketCid<'_>>,
    bytes: &[u8],
    source: S,
    hooks: &mut E,
    identity: J,
    from: F,
    wire_len: usize,
) -> Result<(), conn::Error>
where
    S: sources::Source<B>,
    E: events::Sink<J, F>,
{
    use frames::Disposition;

    if input.egress.lifecycle.state.is_closing() {
        if input.egress.lifecycle.received().is_continue() {
            input.mark(conn::Effects::TRANSMIT);
        }
        return Ok(());
    }
    let epoch = meta.epoch();
    let local = input.peer.local;
    let Some(fresh) = epoch
        .bind(&input.receive.packet_numbers.spaces)
        .admit(meta.number())
    else {
        return Ok(());
    };
    let mut pruned = epochs::Discarded::default();
    let mut pending = conn::Effects::<TRACKED>::none();
    let slots = input
        .receive
        .datagram_capacity
        .get()
        .saturating_sub(input.receive.datagrams.len());
    let max = input.receive.local_max_datagram_frame_size;
    let mut elicit = false;
    let work = &mut scratch.storage;
    let buffers = &mut work.buffers;
    buffers.segments.clear();
    buffers.parts.clear();
    let result = work.records.with(bytes, |mut records| {
        let body = records.body();
        let mut build = Build::new();
        if let Some(error) =
            build.read(&mut records, meta.kind(), local, slots, max, &mut elicit)?
        {
            return record::reject(error, hooks, from, wire_len);
        }
        let now = meta.now;
        if let Some(index) = build.close
            && let Kind::ConnectionClose { code, reason } = &records.get(index).kind
        {
            let conn = &mut *input;
            check::validate(
                &conn.streams.state,
                records.as_slice(),
                epoch.bind(&conn.egress.recovery.spaces).next_pn,
                cid.as_ref(),
            )?;
            let reason = body::resolve(body, reason.clone()).map_err(conn::Error::FrameBody)?;
            use crate::conn::life::status::phase::Close;
            use close::Code;
            use o3::alloc::VecExt as _;

            let mut buffer = mem::take(&mut conn.scratch.frames);
            buffer.clear();
            let reason = if buffer.capacity() < reason.len() {
                drop(buffer);
                match Vec::try_new(reason.len()) {
                    Ok(mut owned) => {
                        owned.extend_from_slice(reason);
                        Ok(owned)
                    }
                    Err(error) => Err(error),
                }
            } else {
                buffer.extend_from_slice(reason);
                Ok(buffer)
            };
            conn.egress.lifecycle.pending_close = Some(match *code {
                Code::Application(error) => Close::PeerApplication {
                    error_code: error,
                    reason,
                },
                Code::Transport {
                    error_code: error,
                    frame_type: kind,
                } => Close::PeerTransport {
                    error_code: error,
                    frame_type: kind,
                    reason,
                },
            });
            if conn.drain().is_break() {
                pending.insert(conn::Effects::LIFECYCLE);
            }
            conn.try_terminal(now)?;
            return Ok(frames::Disposition::Drop);
        }
        apply::packet(
            input,
            &mut records,
            &mut build,
            buffers,
            meta,
            cid,
            source,
            &mut pending,
            &mut pruned,
            hooks,
            identity,
            from,
            wire_len,
        )
    });
    let machine = &mut *input;
    let result = match result {
        Ok(Disposition::Commit) => 'commit: {
            let idle = match machine.egress.try_idle(&machine.peer, Some(meta.now), None) {
                Ok(idle) => idle,
                Err(error) => break 'commit Err(conn::Error::Timing(error)),
            };
            if epoch == conn::Epoch::Handshake
                && matches!(local, Initiator::Server)
                && machine.handshake.keys.long.initial().is_some()
            {
                machine.discard(conn::Epoch::Initial);
                pending.insert(conn::Effects::RECOVERY);
                if let Err(error) =
                    machine
                        .egress
                        .try_update(&machine.handshake.keys, local, meta.now)
                {
                    break 'commit Err(conn::Error::Timing(error));
                }
            }
            let schedule = machine
                .receive
                .packet_numbers
                .commit(epoch, fresh, elicit, meta.now);
            pruned.apply(&mut machine.receive.packet_numbers);
            if let numbers::Schedule::Changed = schedule {
                pending.insert(conn::Effects::OUTPUT);
                pending.project(conn::DeadlineMode::Earlier);
            }
            machine.egress.activity.last_activity = Some(meta.now);
            machine.egress.recovery.timer.idle = idle;
            machine
                .egress
                .activity
                .ack_eliciting_sent_since_last_receive = false;
            Ok(())
        }
        Ok(Disposition::Drop) => 'drop: {
            if !machine.egress.lifecycle.state.is_closing() {
                let idle = match machine.egress.try_idle(
                    &machine.peer,
                    machine.egress.activity.last_activity,
                    None,
                ) {
                    Ok(idle) => idle,
                    Err(error) => {
                        break 'drop Err(conn::Error::Timing(machine.fail_timing(error)));
                    }
                };
                machine.egress.recovery.timer.idle = idle;
            }
            pruned.apply(&mut machine.receive.packet_numbers);
            Ok(())
        }
        Err(error) => Err(error),
    };
    if let Err(error) = &result {
        pruned.apply(&mut machine.receive.packet_numbers);
        machine.reject(error);
    }
    if machine.path.local.is_dirty() || machine.path.peer.is_dirty() {
        pending.insert(conn::Effects::ROUTING);
    }
    machine.peer.reconcile.merge(pending);
    result
}
