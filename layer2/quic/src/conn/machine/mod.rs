use crate::conn::output::transmit::{self, Admission, batch};
use crate::conn::wire::packet;
use crate::proto::recovery::pmtud;
use crate::wire::packet::long::retry;
use o3::alloc;
use std::{collections, ops, time};

pub(in crate::conn) mod storage;

use crate::proto::{datagram, path::Peer};
use crate::{conn, errors, stream};
use conn::stream::Streams;
use conn::{Effects, Epoch, Timing, output, wire};
use output::{control, journals::table, recovery::epochs};
use path::reset;
use transmit::permit::fit;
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
    pub fn view(&self) -> conn::life::status::View<'_, 'd, DOMAIN, B, TRACKED> {
        conn::life::status::View::new(self)
    }

    pub(crate) fn mark(&mut self, bits: u8) {
        self.peer.reconcile.insert(bits);
    }

    pub(crate) fn queue_datagram(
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
        self.mark(Effects::TRANSMIT);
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
            .min(usize::from(self.path.address.max_payload().get()));
        let by_pmtu = datagram::Arena::payload_max(bytes, self.path.peer.id().len())?;
        Some(by_peer.min(by_pmtu))
    }

    pub(in crate::conn) fn is_closing(&self) -> bool {
        matches!(
            self.egress.lifecycle.state,
            conn::State::Closing | conn::State::Draining | conn::State::Closed
        )
    }

    fn end(&mut self) {
        if self.is_closing() {
            return;
        }
        self.streams.state.receive.map.discard();
        self.receive.datagrams = collections::VecDeque::new();
        self.egress.datagrams.clear();
        if self.peer.application_deadline.is_some() || self.peer.application_timeout {
            self.peer.application_deadline = None;
            self.peer.application_timeout = false;
        }
        self.peer.reconcile.set_ready(false);
    }

    pub(in crate::conn) fn close_now(&mut self) {
        self.end();
        self.egress.lifecycle.state = conn::State::Closed;
    }

    /// Enforces the admission deadline or admits fixed terminal retention.
    pub(in crate::conn) fn try_terminal(&mut self, now: time::Instant) -> Result<bool, Timing> {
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
                        .try_terminal(&self.handshake.keys, now)
                        .map_err(|error| self.fail_timing(error))?;
                    self.egress.lifecycle.deadline = Some(deadline);
                    self.peer.reconcile.insert(Effects::LIFECYCLE);
                    deadline
                }
            },
        };
        if now >= deadline {
            self.close_now();
            self.peer.reconcile.insert(Effects::LIFECYCLE);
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
        self.end();
        self.egress.lifecycle.state = conn::State::Draining;
        true
    }

    pub fn try_loss(&mut self, now: time::Instant) -> Result<(), Timing> {
        if self.try_terminal(now)? {
            return Ok(());
        }
        if let Some(idle) = self.egress.recovery.timer.idle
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
                egress,
                control,
                handshake: tls,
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
        epochs::discard(&mut self.egress, &mut self.handshake, epoch);
        self.receive.packet_numbers.discard(epoch);
        self.receive.crypto.discard(epoch);
    }

    pub(in crate::conn) fn try_pto(&mut self) -> Result<(time::Duration, time::Duration), Timing> {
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

    pub(in crate::conn) fn fail_timing(&mut self, error: Timing) -> Timing {
        self.close_now();
        self.peer.reconcile.insert(Effects::LIFECYCLE);
        error
    }

    pub(in crate::conn) fn reset(&mut self, source: Option<Peer>, token: reset::Token) -> Reset {
        if self.egress.lifecycle.state == conn::State::Handshaking
            || !self.path.ingress().has_reset(source, token)
        {
            return Reset::Ignore;
        }
        let _ = self.drain();
        self.control.probe.record_reset();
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
            let changed = self.egress.lifecycle.state != conn::State::Closed;
            self.close_now();
            if changed {
                self.peer.reconcile.insert(Effects::LIFECYCLE);
            }
            return;
        }
        if let Some(code) = error.close_code()
            && self.queue_close(conn::life::status::phase::Close::LocalTransport(code))
        {
            self.peer.reconcile.insert(Effects::LIFECYCLE);
        }
    }

    pub(crate) fn queue_close(&mut self, close: conn::life::status::phase::Close) -> bool {
        if self.is_closing() {
            return false;
        }
        self.end();
        self.egress.lifecycle.pending_close = Some(close);
        self.egress.lifecycle.deadline = None;
        self.egress.lifecycle.state = conn::State::Closing;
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

    pub fn send(
        &mut self,
        now: time::Instant,
    ) -> (Vec<retry::Suffix>, Result<(), transmit::Error>) {
        let packets = if self.control.has_output() {
            1
        } else {
            conn::MAX_BATCH_PACKETS
        };
        let capacity = self.egress.datagrams.pending_datagrams.len().min(packets);
        let mut out = match alloc::VecExt::try_new(capacity) {
            Ok(out) => out,
            Err(error) => {
                return (
                    Vec::new(),
                    Err(Admission::Packets {
                        error,
                        requested: capacity,
                    }
                    .into()),
                );
            }
        };
        let result = batch::fill::<DOMAIN, B, 0, _, 0, 1>(
            self,
            &mut out,
            &(),
            now,
            packets,
            pmtud::MAX_PMTU as usize,
            &mut [],
        );
        (out, result)
    }

    pub fn send_into<'a>(
        &mut self,
        bytes: &'a mut Vec<u8>,
        ranges: &'a mut Vec<ops::Range<u16>>,
        now: time::Instant,
        packets: usize,
        maximum: usize,
    ) -> (
        impl ExactSizeIterator<Item = &'a mut [u8]> + use<'a, 'd, DOMAIN, B>,
        Result<(), transmit::Error>,
    ) {
        let maximum = maximum.min(self.egress.cc.metrics().current_mtu() as usize);
        let packets = packets
            .min(conn::MAX_BATCH_PACKETS)
            .min(if self.control.has_output() {
                1
            } else {
                conn::MAX_BATCH_PACKETS
            });
        bytes.clear();
        ranges.clear();
        let result = batch::fill::<DOMAIN, B, 0, _, 0, 1>(
            self,
            &mut (&mut *bytes, &mut *ranges),
            &(),
            now,
            packets,
            maximum,
            &mut [],
        );
        // SAFETY: only successful publication appended to these cleared, exclusively held owners.
        let packets = unsafe { packet::raw::packets(bytes.as_mut_slice(), ranges.as_slice()) };
        (packets, result)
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
            self.mark(Effects::NOTIFY);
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
