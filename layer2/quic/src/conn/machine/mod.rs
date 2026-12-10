use crate::conn::output::control;
use crate::conn::output::transmit;
use o3::base::cell::region::Identity;
use std::{collections, ops::ControlFlow, time};

pub(super) mod packets;
pub(in crate::conn) mod storage;

use crate::proto::path::Peer;
use crate::{conn, stream};
use conn::stream::Streams;
use conn::{Effects, Epoch, Timing, output, wire};
use conn::{
    life::status::{View, phase::Close},
    scope::Access,
};
use output::{journals::table, recovery::epochs};
use path::reset;
use transmit::permit::fit;
use wire::{path, tls};

pub(crate) enum Reset {
    Ignore,
    Accept,
}

pub(in crate::conn) struct Protocol<const DOMAIN: u8> {
    pub(in crate::conn) egress: output::Egress,
    pub(in crate::conn) control: control::State,
    pub(in crate::conn) handshake: tls::Handshake<DOMAIN>,
    pub(in crate::conn) path: path::State,
}

pub struct Machine<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize = 1> {
    pub(in crate::conn) protocol: Protocol<DOMAIN>,
    pub(in crate::conn) streams: Streams<'d, B>,
    pub(in crate::conn) receive: conn::ReceiveState<B>,
    pub(in crate::conn) scratch: conn::Scratch,
    pub(in crate::conn) peer: conn::PeerState<TRACKED>,
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize> Machine<'d, DOMAIN, B, TRACKED> {
    pub fn view(&self) -> View<'_, 'd, DOMAIN, B, TRACKED> {
        View { conn: self }
    }

    pub(crate) fn mark(&mut self, bits: u8) {
        self.peer.reconcile.insert(bits);
    }

    fn end(&mut self) {
        if self.protocol.egress.lifecycle.state.is_closing() {
            return;
        }
        self.streams.state.receive.map.discard();
        self.receive.datagrams = collections::VecDeque::new();
        self.protocol.egress.datagrams.clear();
        if self.peer.application_deadline.is_some() || self.peer.application_timeout {
            self.peer.application_deadline = None;
            self.peer.application_timeout = false;
        }
        self.peer.reconcile.set_ready(false);
    }

    pub(in crate::conn) fn close_now(&mut self) {
        self.end();
        self.protocol.egress.lifecycle.state = conn::State::Closed;
    }

    /// Enforces the admission deadline or admits fixed terminal retention.
    pub(in crate::conn) fn try_terminal(&mut self, now: time::Instant) -> Result<bool, Timing> {
        let deadline = match self.protocol.egress.lifecycle.state {
            conn::State::Handshaking => match self.protocol.egress.lifecycle.deadline {
                Some(deadline) => deadline,
                None => return Ok(false),
            },
            conn::State::Established => return Ok(false),
            conn::State::Closed => return Ok(true),
            conn::State::Closing | conn::State::Draining => {
                match self.protocol.egress.lifecycle.deadline {
                    Some(deadline) => deadline,
                    None => {
                        let deadline = self
                            .protocol
                            .egress
                            .try_terminal(&self.protocol.handshake.keys, now)
                            .map_err(|error| self.fail_timing(error))?;
                        self.protocol.egress.lifecycle.deadline = Some(deadline);
                        self.peer.reconcile.insert(Effects::LIFECYCLE);
                        deadline
                    }
                }
            }
        };
        if now >= deadline {
            self.close_now();
            self.peer.reconcile.insert(Effects::LIFECYCLE);
        }
        Ok(self.protocol.egress.lifecycle.state.is_closing())
    }

    pub(in crate::conn) fn drain(&mut self) -> ControlFlow<()> {
        if matches!(
            self.protocol.egress.lifecycle.state,
            conn::State::Draining | conn::State::Closed
        ) {
            return ControlFlow::Continue(());
        }
        if !self.protocol.egress.lifecycle.state.is_closing() {
            self.protocol.egress.lifecycle.deadline = None;
        }
        self.end();
        self.protocol.egress.lifecycle.state = conn::State::Draining;
        ControlFlow::Break(())
    }

    pub fn try_loss(&mut self, now: time::Instant) -> Result<(), Timing> {
        if self.try_terminal(now)? {
            return Ok(());
        }
        if let Some(idle) = self.protocol.egress.recovery.timer.idle
            && now >= idle
        {
            self.close_now();
            self.peer.reconcile.insert(Effects::LIFECYCLE);
            return Ok(());
        }
        let Some(deadline) = fit::loss_deadline(self) else {
            return Ok(());
        };
        if now < deadline {
            return Ok(());
        }
        let result = 'loss: {
            let Self {
                protocol:
                    Protocol {
                        egress,
                        control,
                        handshake: tls,
                        ..
                    },
                streams,
                ..
            } = &mut *self;
            let lost = match table::try_loss(egress, control, tls, &mut streams.state, now, false) {
                Ok(lost) => lost,
                Err(error) => break 'loss Err(error),
            };
            if !lost && let Some(epoch) = egress.recovery.timer.pto_epoch {
                egress.recovery.probe.epoch = Some(epoch);
                egress.recovery.probe.allowance.arm();
                tls.crypto.arm_probes(epoch);
                if epoch == Epoch::Application {
                    control.storage.arm();
                    streams.transmit.deliveries.arm_probes();
                }
                egress.recovery.probe.count.increment();
            }
            egress.try_update(&tls.keys, streams.local(), now)
        };
        match result {
            Ok(()) => Ok(()),
            Err(error) => Err(self.fail_timing(error)),
        }
    }

    pub(in crate::conn) fn discard(&mut self, epoch: Epoch) {
        epochs::discard(
            &mut self.protocol.egress,
            &mut self.protocol.handshake,
            epoch,
        );
        self.receive.packet_numbers.discard(epoch);
        self.receive.crypto.discard(epoch);
    }

    pub(in crate::conn) fn try_pto(&mut self) -> Result<(time::Duration, time::Duration), Timing> {
        let delay = match &self.peer.transport_params {
            Some(params) => time::Duration::from_millis(u64::from(params.timing().ack_ms())),
            None => time::Duration::ZERO,
        };
        self.protocol
            .egress
            .recovery
            .rtt
            .try_pto(delay)
            .map(|pto| (delay, pto))
            .map_err(|error| self.fail_timing(error))
    }

    pub(in crate::conn) fn fail_timing(&mut self, error: Timing) -> Timing {
        self.close_now();
        self.peer.reconcile.insert(Effects::LIFECYCLE);
        error
    }

    pub(in crate::conn) fn reset(&mut self, source: Option<Peer>, token: reset::Token) -> Reset {
        if self.protocol.egress.lifecycle.state == conn::State::Handshaking
            || !self.protocol.path.ingress().has_reset(source, token)
        {
            return Reset::Ignore;
        }
        let _ = self.drain();
        self.protocol.control.probe.record_reset();
        Reset::Accept
    }

    pub(in crate::conn) fn reject(&mut self, error: &conn::Error) {
        if let conn::Error::Timing(error) = error {
            self.fail_timing(*error);
            return;
        }
        if matches!(
            error,
            conn::Error::AeadLimitReached | conn::Error::ConnectionIdUnavailable
        ) {
            let changed = self.protocol.egress.lifecycle.state != conn::State::Closed;
            self.close_now();
            if changed {
                self.peer.reconcile.insert(Effects::LIFECYCLE);
            }
            return;
        }
        if let Some(code) = error.close_code()
            && self.queue_close(Close::LocalTransport(code)).is_break()
        {
            self.peer.reconcile.insert(Effects::LIFECYCLE);
        }
    }

    pub(crate) fn queue_close(&mut self, close: Close) -> ControlFlow<()> {
        if self.protocol.egress.lifecycle.state.is_closing() {
            return ControlFlow::Continue(());
        }
        self.end();
        self.protocol.egress.lifecycle.pending_close = Some(close);
        self.protocol.egress.lifecycle.deadline = None;
        self.protocol.egress.lifecycle.state = conn::State::Closing;
        ControlFlow::Break(())
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv> Machine<'d, DOMAIN, B, 0> {
    pub fn access<R>(
        &mut self,
        run: impl for<'conn> FnOnce(Access<'conn, 'd, DOMAIN, B, 0>) -> R,
    ) -> R {
        self.scoped((), |access, ()| run(access))
    }
}

impl<'d, const DOMAIN: u8, B: stream::Recv, const TRACKED: usize> Machine<'d, DOMAIN, B, TRACKED> {
    pub(crate) fn scoped<T, R>(
        &mut self,
        with: T,
        run: impl for<'conn> FnOnce(Access<'conn, 'd, DOMAIN, B, TRACKED>, &'conn mut T) -> R,
    ) -> R {
        Identity::scope_mut(&mut (self, with), |brand, (machine, with)| {
            run(Access::new(machine, brand), with)
        })
    }
}
