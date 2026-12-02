use std::{collections, time};

pub(in crate::conn) mod storage;

use crate::proto::{datagram, path::Peer};
use crate::{conn, errors, stream};
use conn::stream::Streams;
use conn::{output, wire};
use output::control;
use path::reset;
use wire::{path, tls};

pub(crate) enum Reset {
    Ignore,
    Accept,
}

pub struct Machine<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize = 1> {
    pub(in crate::conn) egress: output::Egress,
    pub(in crate::conn) control: control::Pending,
    pub(in crate::conn) handshake: tls::Handshake<DOMAIN>,
    pub(in crate::conn) path: path::State,
    pub(in crate::conn) streams: Streams<'d, B>,
    pub(in crate::conn) receive: conn::ReceiveState<B>,
    pub(in crate::conn) scratch: conn::Scratch,
    pub(in crate::conn) peer: conn::PeerState<TRACKED>,
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize> Machine<'d, DOMAIN, B, TRACKED> {
    pub fn view(
        &self,
    ) -> conn::life::status::View<'_, 'd, DOMAIN, B, conn::life::status::RawTime, TRACKED> {
        conn::life::status::View::new(self, conn::life::status::RawTime::new())
    }

    pub(crate) fn mark(&mut self, bits: u8) {
        self.peer.reconcile.insert(bits);
    }

    pub(in crate::conn) fn queue_datagram(
        &mut self,
        data: Vec<u8>,
    ) -> Result<(), errors::SendFailure<Vec<u8>>> {
        let Some(max) = self.datagram_max_payload() else {
            return Err(errors::SendFailure::Unsupported(data));
        };
        if data.len() > max {
            return Err(errors::SendFailure::TooLarge(data));
        }
        self.egress.datagrams.try_push(data)?;
        self.mark(conn::Effects::TRANSMIT);
        Ok(())
    }

    pub(crate) fn datagram_max_payload(&self) -> Option<usize> {
        let peer = self
            .peer
            .transport_params
            .as_ref()
            .and_then(|params| params.flow().datagram())?;
        if peer == 0 {
            return None;
        }
        let by_peer = usize::try_from(peer).ok()?.saturating_sub(1);
        let bytes = usize::try_from(self.egress.cc.metrics().current_mtu())
            .ok()?
            .min(usize::from(self.path.output_max_payload().get()));
        let by_pmtu = datagram::Arena::payload_max(bytes, self.path.peer.id().len())?;
        Some(by_peer.min(by_pmtu))
    }

    /// Called only by mux installation, before publishing the admitted slot.
    pub(crate) fn try_open(
        &mut self,
        now: time::Instant,
        lifetime: Option<o3::base::time::Positive>,
    ) -> Result<(), conn::Timing> {
        self.egress.lifecycle.deadline = lifetime
            .map(|lifetime| conn::Timing::try_deadline(now, lifetime.get()))
            .transpose()?;
        Ok(())
    }

    pub(in crate::conn) fn deadline(&self) -> Option<time::Instant> {
        if self.is_closing() {
            None
        } else {
            self.peer.application_deadline
        }
    }

    pub(in crate::conn) fn is_closing(&self) -> bool {
        matches!(
            self.egress.lifecycle.state,
            conn::State::Closing | conn::State::Draining | conn::State::Closed
        )
    }

    fn discard_queued(&mut self) {
        if self.is_closing() {
            return;
        }
        self.streams.state.receive.map.discard();
        self.receive.datagrams = collections::VecDeque::new();
        self.egress.datagrams.clear();
    }

    pub(in crate::conn) fn close_now(&mut self) {
        self.discard_queued();
        self.egress.lifecycle.state = conn::State::Closed;
        self.set_deadline(None);
        self.peer.reconcile.set_ready(false);
    }

    /// Enforces the admission deadline or admits fixed terminal retention.
    pub(in crate::conn) fn try_terminal(
        &mut self,
        now: time::Instant,
    ) -> Result<bool, conn::Timing> {
        let deadline = match self.egress.lifecycle.state {
            conn::State::Handshaking => match self.egress.lifecycle.deadline {
                Some(deadline) => deadline,
                None => return Ok(false),
            },
            conn::State::Established => return Ok(false),
            conn::State::Closed => return Ok(true),
            conn::State::Closing | conn::State::Draining => match self.egress.lifecycle.deadline {
                Some(deadline) => deadline,
                None => {
                    let deadline = self
                        .egress
                        .try_terminal_deadline(&self.handshake.keys, now)
                        .map_err(|error| self.fail_timing(error))?;
                    self.egress.lifecycle.deadline = Some(deadline);
                    self.peer.reconcile.insert(conn::Effects::LIFECYCLE);
                    deadline
                }
            },
        };
        if now >= deadline {
            self.close_now();
            self.peer.reconcile.insert(conn::Effects::LIFECYCLE);
        }
        Ok(self.is_closing())
    }

    pub(in crate::conn) fn drain(&mut self) -> bool {
        if matches!(
            self.egress.lifecycle.state,
            conn::State::Draining | conn::State::Closed
        ) {
            return false;
        }
        if !self.is_closing() {
            self.egress.lifecycle.deadline = None;
        }
        self.discard_queued();
        self.egress.lifecycle.state = conn::State::Draining;
        self.set_deadline(None);
        self.peer.reconcile.set_ready(false);
        true
    }

    pub(in crate::conn) fn set_deadline(&mut self, due: Option<time::Instant>) -> conn::Mutation {
        let due = due.filter(|_| !self.is_closing());
        if self.peer.application_deadline == due && !self.peer.application_timeout {
            return conn::Mutation::Unchanged;
        }
        self.peer.application_deadline = due;
        self.peer.application_timeout = false;
        if due.is_some() {
            conn::Mutation::Replaced
        } else {
            conn::Mutation::Cleared
        }
    }

    pub(in crate::conn) fn try_pto(
        &mut self,
    ) -> Result<(time::Duration, time::Duration), conn::Timing> {
        let delay = match &self.peer.transport_params {
            Some(params) => time::Duration::from_millis(u64::from(params.timing().ack_ms())),
            None => time::Duration::ZERO,
        };
        self.egress
            .recovery
            .rtt
            .try_pto(delay)
            .map(|pto| (delay, pto))
            .map_err(|error| self.fail_timing(error))
    }

    pub(in crate::conn) fn try_timers(
        &mut self,
        now: time::Instant,
        changed: bool,
        admitted: Option<(time::Duration, time::Duration)>,
    ) -> Result<(), conn::Timing> {
        let timer = self
            .egress
            .try_prepare_timer(&self.handshake.keys, &self.peer, now, changed, admitted)
            .map_err(|error| self.fail_timing(error))?;
        self.egress.recovery.timer = timer;
        Ok(())
    }

    pub(in crate::conn) fn try_idle(&mut self) -> Result<(), conn::Timing> {
        if self.is_closing() {
            return Ok(());
        }
        let idle = self
            .egress
            .try_idle_deadline(&self.peer, self.egress.activity.last_activity, None)
            .map_err(|error| self.fail_timing(error))?;
        self.egress.recovery.timer.idle = idle;
        Ok(())
    }

    pub(in crate::conn) fn fail_timing(&mut self, error: conn::Timing) -> conn::Timing {
        self.close_now();
        self.peer.reconcile.insert(conn::Effects::LIFECYCLE);
        error
    }

    pub(in crate::conn) fn reset(&mut self, source: Option<Peer>, token: reset::Token) -> Reset {
        if self.egress.lifecycle.state == conn::State::Handshaking
            || !self.path.ingress().has_reset(source, token)
        {
            return Reset::Ignore;
        }
        let _ = self.drain();
        self.control.record_reset();
        Reset::Accept
    }

    pub(in crate::conn) fn close(&mut self, error: &conn::Error) -> bool {
        if let conn::Error::Timing(error) = error {
            let changed = self.egress.lifecycle.state != conn::State::Closed;
            self.fail_timing(*error);
            return changed;
        }
        if matches!(
            error,
            conn::Error::AeadLimitReached | conn::Error::ConnectionIdUnavailable
        ) {
            let changed = self.egress.lifecycle.state != conn::State::Closed;
            self.close_now();
            return changed;
        }
        let Some(code) = error.close_code() else {
            return false;
        };
        self.queue_close(conn::life::status::phase::Close::LocalTransport(code))
    }

    pub(in crate::conn) fn queue_close(&mut self, close: conn::life::status::phase::Close) -> bool {
        if self.is_closing() {
            return false;
        }
        self.discard_queued();
        self.egress.lifecycle.pending_close = Some(close);
        self.egress.lifecycle.deadline = None;
        self.egress.lifecycle.state = conn::State::Closing;
        self.set_deadline(None);
        self.peer.reconcile.set_ready(false);
        true
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Machine<'d, DOMAIN, B, 0> {
    pub fn recv(
        &mut self,
        work: &mut conn::Workspace,
        wire: &mut [u8],
        now: time::Instant,
    ) -> Result<(), conn::Error> {
        let len = wire.len();
        self.receive(
            work,
            None,
            crate::wire::packet::long::Datagram::protected(wire),
            (),
            now,
            &mut (),
            (),
            (),
            len,
        )
        .0
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize> Machine<'d, DOMAIN, B, TRACKED> {
    pub fn try_datagram(&mut self, data: Vec<u8>) -> Result<(), errors::SendFailure<Vec<u8>>> {
        if self.is_closing() {
            return Err(errors::SendFailure::Closed(data));
        }
        self.queue_datagram(data)
    }

    pub fn recv_datagram(&mut self) -> Option<B> {
        if self.is_closing() {
            return None;
        }
        let result = self.receive.datagrams.pop_front();
        if result.is_some() {
            self.mark(conn::Effects::NOTIFY);
        }
        result
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Machine<'d, DOMAIN, B, 0> {
    pub fn access<R>(
        &mut self,
        run: impl for<'conn> FnOnce(conn::scope::Access<'conn, 'd, DOMAIN, B, 0>) -> R,
    ) -> R {
        o3::base::cell::region::Identity::scope_mut(self, |brand, machine| {
            run(conn::scope::Access::new(machine, brand))
        })
    }
}
