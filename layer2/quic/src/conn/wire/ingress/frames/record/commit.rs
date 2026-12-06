use crate::conn::wire::ingress::{
    bodies, events,
    frames::{self, record},
};
use crate::proto::recovery::numbers;
use crate::wire::{
    frame::{body, close},
    stream::Initiator,
};
use crate::{conn, stream};
use record::{Kind, apply, check, sources};
use std::mem;

impl<P: o3::buffer::raw::Source> bodies::Packet<P> {
    pub(in crate::conn::wire::ingress) fn ingest<
        'd,
        const DOMAIN: u8,
        B: stream::Recv,
        const TRACKED: usize,
        S,
        J: Copy,
        F: Copy,
        E,
    >(
        &self,
        input: &mut conn::Machine<'d, DOMAIN, B, TRACKED>,
        scratch: &mut conn::Workspace,
        route: Option<crate::conn::wire::path::local::Key>,
        source: S,
        observer: &mut events::Datagram<'_, J, F, E>,
    ) -> Result<(), conn::Error>
    where
        S: sources::Source<B>,
        E: events::Sink<J, F>,
    {
        use frames::Disposition;

        let meta = self.meta;
        let (cid, bytes) = sources::raw::project(self, route);

        if input.protocol.egress.lifecycle.state.is_closing() {
            if input.protocol.egress.lifecycle.received().is_continue() {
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
            if let Some(error) = records.read(meta.kind(), local, slots, max, &mut elicit)? {
                return record::reject(error, observer);
            }
            let now = meta.now;
            if let Some(index) = records.close
                && let Kind::ConnectionClose { code, reason } = &records.get(index).kind
            {
                let conn = &mut *input;
                check::validate(
                    &conn.streams.state,
                    records.as_slice(),
                    epoch.bind(&conn.protocol.egress.recovery.spaces).next_pn,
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
                conn.protocol.egress.lifecycle.pending_close = Some(match *code {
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
                    conn.mark(conn::Effects::LIFECYCLE);
                }
                conn.try_terminal(now)?;
                return Ok(frames::Disposition::Drop);
            }
            apply::packet(input, &mut records, buffers, meta, cid, source, observer)
        });
        let machine = &mut *input;
        let result = match result {
            Ok(Disposition::Commit) => 'commit: {
                let idle =
                    match machine
                        .protocol
                        .egress
                        .try_idle(&machine.peer, Some(meta.now), None)
                    {
                        Ok(idle) => idle,
                        Err(error) => break 'commit Err(conn::Error::Timing(error)),
                    };
                if epoch == conn::Epoch::Handshake
                    && matches!(local, Initiator::Server)
                    && machine.protocol.handshake.keys.long.initial().is_some()
                {
                    machine.discard(conn::Epoch::Initial);
                    machine.mark(conn::Effects::RECOVERY);
                    if let Err(error) = machine.protocol.egress.try_update(
                        &machine.protocol.handshake.keys,
                        local,
                        meta.now,
                    ) {
                        break 'commit Err(conn::Error::Timing(error));
                    }
                }
                let schedule = machine
                    .receive
                    .packet_numbers
                    .commit(epoch, fresh, elicit, meta.now);
                if let numbers::Schedule::Changed = schedule {
                    machine.mark(conn::Effects::OUTPUT);
                    machine.peer.reconcile.project(conn::DeadlineMode::Earlier);
                }
                machine.protocol.egress.activity.last_activity = Some(meta.now);
                machine.protocol.egress.recovery.timer.idle = idle;
                machine
                    .protocol
                    .egress
                    .activity
                    .ack_eliciting_sent_since_last_receive = false;
                Ok(())
            }
            Ok(Disposition::Drop) => 'drop: {
                if !machine.protocol.egress.lifecycle.state.is_closing() {
                    let idle = match machine.protocol.egress.try_idle(
                        &machine.peer,
                        machine.protocol.egress.activity.last_activity,
                        None,
                    ) {
                        Ok(idle) => idle,
                        Err(error) => {
                            break 'drop Err(conn::Error::Timing(machine.fail_timing(error)));
                        }
                    };
                    machine.protocol.egress.recovery.timer.idle = idle;
                }
                Ok(())
            }
            Err(error) => Err(error),
        };
        if let Err(error) = &result {
            machine.reject(error);
        }
        if machine.protocol.path.local.is_dirty() || machine.protocol.path.peer.is_dirty() {
            machine.mark(conn::Effects::ROUTING);
        }
        result
    }
}
