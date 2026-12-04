use crate::network::{
    conn::{
        Active, Consumed, Inflight, Source,
        egress::storage::Lease,
        event::{SendOutcome, SendSource},
        pool::send::wake,
        slot::{
            transmit::{self, graceful, outcome},
            types,
        },
    },
    wire::{
        self,
        send::{self, Store as _, reclaim::Policy as _},
        terminal,
    },
};
use dope_core::{
    driver::{self, retained::flight, route::Identity},
    io::transfer,
};
use o3::mem;
use std::task::Poll;

/// # Safety
/// `inflight` came from this control's active slot, which is still vacant.
/// No action between taking that slot and this call may install another flight.
pub(crate) unsafe fn complete<
    'w,
    'd: 'w,
    ID: Identity + 'w,
    W: wire::Spec + 'w + 'd,
    const IOV: usize,
>(
    conn: &mut types::Control<'w, 'd, ID, W>,
    flights: &flight::raw::Slots<'d, ID>,
    lane: &mut Option<Lease<'d, IOV>>,
    inflight: Inflight,
    result: Result<transfer::Len, dope_core::Errno>,
    driver: &mut driver::Local<'d>,
) -> (SendOutcome, send::Availability) {
    let origin = inflight.source();
    let mut space = send::Availability::Unchanged;
    let event = 'settled: {
        let failure = 'wire: {
            let bytes = match result {
                Ok(bytes) => bytes,
                Err(error) => {
                    conn.discard();
                    break 'wire SendOutcome::Failed {
                        failure: SendSource::from(origin).failure(error),
                    };
                }
            };
            let Some(fd) = conn.engine.establish.fd() else {
                conn.discard();
                break 'wire SendOutcome::Close;
            };
            let limit = match &inflight {
                Inflight::Data(data) => transfer::Len::from_nonzero(data.bytes),
                Inflight::Shutdown => transfer::Len::ZERO,
            };
            if bytes > limit {
                conn.discard();
                drop(lane.take());
                break 'settled SendOutcome::Invalid {
                    error: transmit::Invalid::Excess {
                        actual: bytes,
                        maximum: limit,
                        source: origin.into(),
                    },
                };
            }
            if let Inflight::Shutdown = inflight {
                conn.engine.lifecycle.close.finish_write();
            }
            let sent = bytes;
            let Some(source) = origin else {
                wake(conn, origin);
                break 'settled SendOutcome::WriteShutdown;
            };
            let target = conn.key().target();
            let end = if conn.engine.lifecycle.close.is_discarded() {
                terminal::Admission::Closed
            } else {
                conn.terminal
                    .send(&mut conn.engine.recv, conn.engine.establish.ready_handle())
            };
            // SAFETY: the caller took this exact slot and retained its vacancy.
            // The effects above do not access the active slot or install a flight.
            let active = unsafe { mem::raw::Storage::vacancy(&mut conn.engine.active) };
            let (submit, free) = match end {
                terminal::Admission::Open(end) => {
                    let (result, free) = W::after_send::<ID>(&mut conn.wire, &mut conn.send, sent);
                    let progress = match result {
                        Ok(()) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                            conn.engine.lifecycle.idle::<false>()
                        }
                        Ok(()) => Active::publish::<_, _, false>(
                            active,
                            &mut conn.engine.lifecycle,
                            source,
                            fd,
                            flights,
                            driver,
                            target,
                            transfer::View::prefix(conn.send.as_slice()),
                        ),
                        Err(cause) => {
                            end.terminal(terminal::Terminal::Failed(cause));
                            if W::Reclaim::RETAINS_DIRECT_INPUT {
                                conn.engine.lifecycle.idle::<true>()
                            } else {
                                Active::publish::<_, _, true>(
                                    active,
                                    &mut conn.engine.lifecycle,
                                    source,
                                    fd,
                                    flights,
                                    driver,
                                    target,
                                    transfer::View::prefix(conn.send.as_slice()),
                                )
                            }
                        }
                    };
                    (progress, free)
                }
                terminal::Admission::Closed => {
                    let (resume, free) = W::settle_send::<ID>(
                        &mut conn.wire,
                        &mut conn.send,
                        sent,
                        conn.terminal.drain(),
                    );
                    let progress = if conn.engine.lifecycle.close.is_discarded() {
                        outcome::Progress::Discarded
                    } else {
                        match resume {
                            Poll::Pending => {
                                conn.engine.lifecycle.wait_send(true);
                                outcome::Progress::Idle
                            }
                            Poll::Ready(()) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                                conn.engine.lifecycle.idle::<true>()
                            }
                            Poll::Ready(()) => Active::publish::<_, _, true>(
                                active,
                                &mut conn.engine.lifecycle,
                                source,
                                fd,
                                flights,
                                driver,
                                target,
                                transfer::View::prefix(conn.send.as_slice()),
                            ),
                        }
                    };
                    (progress, free)
                }
            };
            space = free;
            let progress = match submit {
                outcome::Progress::Rejected(_) => submit,
                outcome::Progress::Discarded => break 'wire SendOutcome::Close,
                _ => graceful::submit_pending(conn, flights, driver, target, source),
            };
            if let outcome::Progress::Rejected(error) = progress {
                if source == Source::Queued
                    && lane.is_none()
                    && conn.engine.lifecycle.close.can_retry(error)
                {
                    break 'settled SendOutcome::Deferred;
                }
                conn.discard();
                break 'wire SendOutcome::Rejected {
                    failure: SendSource::from(origin).failure(error),
                };
            }
            if conn.engine.active.get().is_some() || conn.engine.lifecycle.is_waiting() {
                break 'settled SendOutcome::Pending;
            }
            wake(conn, origin);
            break 'settled match source {
                Source::Direct if lane.take().is_some() => {
                    conn.discard();
                    SendOutcome::Close
                }
                Source::Direct => {
                    let amount = if W::Reclaim::RETAINS_DIRECT_INPUT {
                        sent
                    } else {
                        transfer::Len::ZERO
                    };
                    SendOutcome::Direct {
                        consumed: Consumed::proven(amount),
                    }
                }
                Source::Queued => {
                    let settled = match lane.as_mut() {
                        Some(lease) if W::Reclaim::RETAINS_DIRECT_INPUT => {
                            unsafe { lease.prefix(sent) }.map_err(transmit::Invalid::Egress)
                        }
                        None if W::Reclaim::RETAINS_DIRECT_INPUT => {
                            Err(transmit::Invalid::SettleStale)
                        }
                        _ => Ok(()),
                    };
                    match settled {
                        Ok(()) => SendOutcome::Queued,
                        Err(error) => {
                            drop(lane.take());
                            conn.discard();
                            SendOutcome::Invalid { error }
                        }
                    }
                }
                Source::Terminal => SendOutcome::Terminal,
            };
        };
        match (origin, failure) {
            (Some(Source::Queued), failure) => {
                drop(lane.take());
                failure
            }
            (Some(Source::Direct), failure) if lane.take().is_some() => {
                if matches!(failure, SendOutcome::Close) {
                    conn.discard();
                }
                failure
            }
            (Some(Source::Direct), SendOutcome::Close) => SendOutcome::DirectClosed,
            (Some(Source::Terminal), SendOutcome::Close) => SendOutcome::Terminal,
            (_, failure) => failure,
        }
    };
    (event, space)
}
