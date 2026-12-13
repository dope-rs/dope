use crate::{
    client::{self, protocol},
    conn::{self, id, output::transmit, stream::BoundEvent, wire::path::local},
    errors,
    proto::{datagram::Size, path::Peer},
    runtime::mux::{self, handler, output::Opening, router::routing::issuer},
    stream::{self, release},
    wire::{
        packet::{self, version::Negotiation},
        stream::Initiator,
    },
};
use std::{num::NonZero, pin, time};

pub(crate) struct Slot<'d, C, const DOMAIN: u8, B: stream::Recv, T> {
    pub(crate) conn: conn::Machine<'d, DOMAIN, B>,
    pub(crate) tls: Option<T>,
    pub(crate) connection: Option<C>,
    pub(crate) peer_addr: Peer,
    pub(crate) max_packet_bytes: Size,
    pub(crate) flags: Flags,
}

pub(crate) struct Flags {
    pub(crate) notification: Notification,
    pub(crate) first_flush: bool,
    pub(crate) stream_first: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum Notification {
    Pending,
    Ready,
    Retained,
}

pub(super) fn close<'d, B: stream::Recv, I: id::Temporal, H, const DOMAIN: u8>(
    handler: pin::Pin<&mut H>,
    now: time::Instant,
    app: H::Connection,
    handle: id::Handle<I, DOMAIN>,
) where
    H: handler::Handler<'d, DOMAIN, B, I>,
{
    H::close(handler, handler::Close::new(now), app, handle);
}

impl<'d, C, const DOMAIN: u8, B: stream::Recv, T> Slot<'d, C, DOMAIN, B, T> {
    pub(crate) fn opening<I: Copy>(&self, handle: id::Handle<I, DOMAIN>) -> Option<Opening> {
        let origin = &self.conn.protocol.path.origin;
        (origin.peer_first_scid.is_none() && origin.retry_source_cid.is_none())
            .then(|| handle.into())
    }

    pub(crate) fn rotate(&mut self) -> local::Rotation {
        let conn = &mut self.conn;
        if conn.protocol.egress.lifecycle.state == conn::State::Established
            && matches!(
                conn.protocol
                    .path
                    .local
                    .rotate(&conn.protocol.control, &mut conn.protocol.egress.derived),
                local::Rotation::Queued
            )
        {
            conn.peer
                .reconcile
                .insert(conn::Effects::TRANSMIT | conn::Effects::ROUTING);
            local::Rotation::Queued
        } else {
            local::Rotation::Unavailable
        }
    }

    pub(crate) fn reject_gso(&mut self, path: NonZero<u64>) {
        if self.conn.protocol.path.gso == Some(path) {
            self.conn.protocol.path.gso = None;
        }
    }

    pub(super) fn take_app<I, H>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        handle: id::Handle<I, DOMAIN>,
    ) -> Option<C>
    where
        I: id::Temporal,
        H: handler::Handler<'d, DOMAIN, B, I, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<I, DOMAIN>>,
    {
        let mut app = self.connection.take()?;
        let conn = &mut self.conn;
        if H::CLOSING {
            conn.scoped((handler.as_mut(), &mut app), |access, (handler, app)| {
                H::transition(
                    handler.as_mut(),
                    app,
                    access,
                    handle,
                    handler::Change::Closing,
                )
            });
        }
        conn.streams
            .cancel(&mut conn.peer.reconcile, &mut handler, handle);
        Some(app)
    }

    pub(super) fn notify<I, H>(
        &mut self,
        mut handler: pin::Pin<&mut H>,
        handle: id::Handle<I, DOMAIN>,
        at: I::Observation,
    ) where
        I: id::Temporal,
        H: handler::Handler<'d, DOMAIN, B, I, Connection = C>,
        for<'h> pin::Pin<&'h mut H>: release::Sink<id::Handle<I, DOMAIN>>,
    {
        if self.conn.protocol.egress.lifecycle.state.is_closing() {
            if let Some(app) = self.take_app(handler.as_mut(), handle) {
                close::<B, _, _, DOMAIN>(handler, at.into(), app, handle);
            }
            return;
        }
        let Self {
            conn,
            connection: Some(app),
            flags,
            ..
        } = self
        else {
            return;
        };
        if conn
            .peer
            .reconcile
            .contains(conn::Effects::EARLY_DATA_REJECTED)
        {
            conn.peer
                .reconcile
                .remove(conn::Effects::EARLY_DATA_REJECTED);
            if H::EARLY_REJECTED {
                conn.scoped((handler.as_mut(), &mut *app), |access, (handler, app)| {
                    H::transition(
                        handler.as_mut(),
                        app,
                        access,
                        handle,
                        handler::Change::EarlyRejected,
                    )
                });
            }
            conn.peer.reconcile.insert(conn::Effects::NOTIFY);
            return;
        }
        if conn.protocol.egress.lifecycle.state == conn::State::Established
            && flags.notification != Notification::Ready
        {
            flags.notification = if H::ESTABLISHED
                && conn.scoped((handler.as_mut(), &mut *app), |access, (handler, app)| {
                    H::transition(
                        handler.as_mut(),
                        app,
                        access,
                        handle,
                        handler::Change::Established(at),
                    )
                }) == mux::Disposition::Defer
            {
                Notification::Pending
            } else {
                Notification::Ready
            };
            if flags.notification == Notification::Ready {
                conn.peer.reconcile.insert(conn::Effects::NOTIFY);
            }
            return;
        }
        if H::DATAGRAMS == handler::Delivery::Pull && H::STREAMS == handler::Delivery::Pull {
            if !conn.receive.datagrams.is_empty() || !conn.streams.events.is_empty() {
                conn.peer.reconcile.set_ready(true);
            }
            return;
        }
        let ready = flags.notification == Notification::Ready;
        let first = ready && flags.stream_first;
        for stream in [first, !first] {
            if stream {
                if H::STREAMS == handler::Delivery::Pull {
                    if !conn.streams.events.is_empty() {
                        conn.peer.reconcile.set_ready(true);
                    }
                    continue;
                }
                let mut budget = conn::MAX_FRAMES_PER_PACKET;
                while let Some(event) = conn.streams.events.poll_mux() {
                    flags.stream_first = false;
                    let (event, key) = (event.event(), event.stream_key());
                    let action =
                        conn.scoped((handler.as_mut(), &mut *app), |access, (handler, app)| {
                            let event = BoundEvent::new(access.brand(), event, key);
                            if ready {
                                H::stream::<true>(handler.as_mut(), app, access, handle, event, at)
                            } else {
                                H::stream::<false>(handler.as_mut(), app, access, handle, event, at)
                            }
                        });
                    let accept = action == mux::Disposition::Accept;
                    conn.streams.finish_mux(accept);
                    if !(ready || accept) {
                        break;
                    }
                    conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                    budget -= 1;
                    if !(ready && accept)
                        || budget == 0
                        || !conn.receive.datagrams.is_empty()
                        || conn.protocol.egress.lifecycle.state.is_closing()
                    {
                        return;
                    }
                }
            } else {
                if H::DATAGRAMS == handler::Delivery::Pull {
                    if !conn.receive.datagrams.is_empty() {
                        conn.peer.reconcile.set_ready(true);
                    }
                    continue;
                }
                let Some(data) = conn.receive.datagrams.pop_front() else {
                    continue;
                };
                flags.stream_first = true;
                conn.scoped((handler.as_mut(), &mut *app), |access, (handler, app)| {
                    H::datagram(handler.as_mut(), app, access, handle, data, at)
                });
                conn.peer.reconcile.insert(conn::Effects::NOTIFY);
                return;
            }
        }
    }

    pub(super) fn service(
        &mut self,
        now: time::Instant,
        issuer: &mut impl issuer::Source,
    ) -> Result<(), transmit::Error> {
        let conn = &mut self.conn;
        conn.peer.reconcile.insert(conn::Effects::SCHEDULER);
        if conn
            .peer
            .application_deadline
            .is_some_and(|deadline| deadline <= now)
        {
            conn.peer.application_deadline = None;
            conn.peer.application_timeout = true;
            conn.peer.reconcile.set_ready(true);
        }
        if !conn.protocol.egress.lifecycle.state.is_closing() {
            let (_, pto) = conn.try_pto().map_err(transmit::Error::Timing)?;
            let effects = conn
                .protocol
                .path
                .try_service(now, pto, issuer, &mut conn.protocol.control)
                .map_err(transmit::Error::Path)?;
            conn.peer.reconcile.merge(effects);
        }
        conn.try_loss(now).map_err(transmit::Error::Timing)
    }

    pub(super) fn negotiate(&mut self, vn: Negotiation<'_>) {
        let conn = &mut self.conn;
        if matches!(conn.peer.local, Initiator::Client)
            && conn.protocol.egress.lifecycle.state == conn::State::Handshaking
            && conn.protocol.path.origin.peer_first_scid.is_none()
            && !conn.protocol.control.probe.is_retry()
            && vn.dcid().as_ref() == conn.protocol.path.local.cid().as_ref()
            && vn.scid().as_ref() == conn.protocol.path.origin.original_dcid.as_slice()
            && !vn.contains(packet::QUIC_V1)
        {
            conn.close_now();
            conn.peer.reconcile.insert(conn::Effects::LIFECYCLE);
        }
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv, T> Slot<'d, (), DOMAIN, B, T> {
    pub(super) fn datagram<P, K>(
        &mut self,
        bridge: pin::Pin<&mut client::Bridge<'d, DOMAIN, P, K>>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Result<Option<(client::AttemptId, B)>, errors::Access>
    where
        P: protocol::Protocol<'d, Receive = B>,
        K: client::Backoff,
    {
        self.conn.scoped(bridge, |mut conn, bridge| {
            let Some(bound) = bridge.bind_input(handle, &mut conn)? else {
                return Ok(None);
            };
            let data = conn.machine.receive.datagrams.pop_front();
            let pending = bridge.has_input(&mut conn);
            conn.set_ready(pending);
            Ok(data.map(|data| (bound.attempt_id(), data)))
        })
    }

    pub(super) fn pull_stream<P, K>(
        &mut self,
        bridge: pin::Pin<&mut client::Bridge<'d, DOMAIN, P, K>>,
        handle: id::Handle<id::Driver<'d>, DOMAIN>,
    ) -> Result<Option<(client::AttemptId, protocol::Stream<B>)>, errors::Access>
    where
        P: protocol::Protocol<'d, Receive = B>,
        K: client::Backoff,
    {
        self.conn.scoped(bridge, |mut conn, bridge| {
            let Some(bound) = bridge.bind_input(handle, &mut conn)? else {
                return Ok(None);
            };
            let input = if let Some(event) = conn.machine.streams.events.poll_mux() {
                let (input, accept) = bridge.as_mut().receive(&mut conn, event.event());
                conn.machine.streams.finish_mux(accept);
                input
            } else {
                None
            };
            let pending = bridge.has_input(&mut conn);
            conn.set_ready(pending);
            Ok(input.map(|input| (bound.attempt_id(), input)))
        })
    }
}
