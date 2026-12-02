use std::time;

use o3::alloc;
use rustls::{Error, HandshakeKind, quic};

use crate::conn::life::tls::clients;
use crate::conn::machine::storage::capacity;
use crate::conn::output::{self, control};
use crate::conn::wire::crypto::tx;
use crate::conn::wire::{ingress, path};
use crate::conn::{self, wire};
use crate::proto::param;
use crate::security::{crypto, qkdf};
use crate::stream;
use crate::wire::{packet::kind, stream::Initiator};
use crypto::op;
use qkdf::origin;

pub(in crate::conn) mod ciphers;
mod finish;
mod keys;
pub(in crate::conn) mod packets;
mod peers;
mod progress;
use progress::{Early, Progress, State};

/// Maximum retained CRYPTO output in one packet-number space.
pub(in crate::conn) const MAX_CRYPTO_BYTES: usize = 64 * 1024;

pub(in crate::conn) struct Handshake<const DOMAIN: u8, A = Option<clients::Authority>> {
    tls: quic::Connection,
    progress: Progress,
    pub(in crate::conn) keys: ciphers::State,
    pub(in crate::conn) crypto: tx::Tx,
    pub(in crate::conn) peer: peers::State<A>,
}

#[derive(Default)]
struct Change {
    done: bool,
    reject_early: bool,
    keys_changed: bool,
}

impl<const DOMAIN: u8> Handshake<DOMAIN, ()> {
    pub(in crate::conn) fn bind_auth(self, auth: clients::Authority) -> Handshake<DOMAIN> {
        Handshake {
            tls: self.tls,
            progress: self.progress,
            keys: self.keys,
            crypto: self.crypto,
            peer: self.peer.bind_auth(auth),
        }
    }
}

impl<const DOMAIN: u8, A> Handshake<DOMAIN, A> {
    pub(in crate::conn) fn peer_certificates(
        &self,
    ) -> Option<&[rustls::pki_types::CertificateDer<'static>]> {
        (!self.tls.is_handshaking())
            .then(|| self.tls.peer_certificates())
            .flatten()
    }

    pub(in crate::conn) fn try_new(
        tls: quic::Connection,
        rx: crypto::Key<kind::Initial, origin::Peer, op::Open>,
        tx: crypto::Key<kind::Initial, origin::Local, op::Seal>,
        cap: capacity::Capacity<capacity::Crypto>,
        auth: A,
    ) -> Result<Self, alloc::Error> {
        Ok(Self {
            tls,
            progress: Progress::new(),
            keys: ciphers::State::new(rx, tx),
            crypto: tx::Tx::try_new(cap)?,
            peer: peers::State::new(auth),
        })
    }

    pub(in crate::conn) fn try_start(&mut self) -> Result<(), conn::Error> {
        self.advance().map(|_| ())
    }

    pub(in crate::conn) fn early_params(&self) -> Option<Result<&[u8], conn::Error>> {
        if !matches!(self.progress.early, Early::Offered) {
            return None;
        }
        Some(self.params())
    }

    fn params(&self) -> Result<&[u8], conn::Error> {
        self.tls
            .quic_transport_parameters()
            .ok_or(conn::Error::TransportParameterMismatch)
    }

    fn advance(&mut self) -> Result<Change, conn::Error> {
        match self.progress.state {
            State::Handshaking => {}
            State::Complete => return Ok(Change::default()),
            State::Failed => return Err(conn::Error::ProtocolViolation),
        }
        let result = self.drain();
        if result.is_err() {
            self.progress.state = State::Failed;
        }
        result
    }

    /// Commits each flight before publishing its next keys; failure is terminal.
    fn drain(&mut self) -> Result<Change, conn::Error> {
        let mut outcome = Change::default();
        if matches!(
            self.tls.handshake_kind(),
            Some(HandshakeKind::FullWithHelloRetryRequest)
        ) {
            outcome.reject_early = matches!(self.progress.early, Early::Offered)
                && matches!(self.tls, quic::Connection::Client(_));
            self.progress.early = Early::Rejected;
            self.keys.drop_early();
        }
        if matches!(self.progress.early, Early::Unavailable)
            && self.progress.write == conn::Epoch::Initial
            && let Some(keys) = self.tls.zero_rtt_keys()
        {
            match self.tls {
                quic::Connection::Client(_) => {
                    let key = crypto::Key::try_new(keys)?;
                    self.keys.long.zero_rtt_write = Some(ciphers::LongWrite::new(key));
                }
                quic::Connection::Server(_) => {
                    self.keys.try_admit(keys.packet.integrity_limit())?;
                    self.keys.long.zero_rtt_read = Some(crypto::Key::try_new(keys)?);
                }
            }
            self.progress.early = Early::Offered;
        }
        loop {
            let change = self
                .crypto
                .bytes
                .try_write(self.progress.write, &mut self.tls)
                .map_err(conn::Error::Tls)?;
            match change {
                Some(quic::KeyChange::Handshake { keys }) => {
                    self.keys.try_admit(keys.remote.packet.integrity_limit())?;
                    let read = crypto::Key::try_new(keys.remote)?;
                    let write = crypto::Key::try_new(keys.local)?;
                    self.keys.long.handshake_read = Some(read);
                    self.keys.long.handshake_write = Some(ciphers::LongWrite::new(write));
                    self.progress.read = conn::Epoch::Handshake;
                    self.progress.write = conn::Epoch::Handshake;
                }
                Some(quic::KeyChange::OneRtt { keys, next }) => {
                    self.keys.try_install(keys, next)?;
                    self.keys.long.zero_rtt_write = None;
                    self.progress.write = conn::Epoch::Application;
                }
                None => break,
            }
            outcome.keys_changed = true;
        }
        if matches!(self.progress.state, State::Handshaking) && !self.tls.is_handshaking() {
            let accepted = match &self.tls {
                quic::Connection::Client(tls) => tls.is_early_data_accepted(),
                quic::Connection::Server(_) => matches!(self.progress.early, Early::Offered),
            };
            if accepted {
                self.peer.accept_early();
            } else if matches!(self.progress.early, Early::Offered) {
                self.keys.long.zero_rtt_write = None;
                self.progress.early = Early::Rejected;
                outcome.reject_early = true;
            }
            self.progress.state = State::Complete;
            self.progress.read = conn::Epoch::Application;
            outcome.done = true;
        }
        Ok(outcome)
    }

    pub(in crate::conn) fn discard(&mut self, epoch: conn::Epoch) {
        self.keys.discard(epoch);
        self.crypto.discard(epoch);
    }
}

impl<const DOMAIN: u8> Handshake<DOMAIN> {
    pub(in crate::conn::wire) fn read<'d, B, J, F, E, const TRACKED: usize>(
        &mut self,
        epoch: conn::Epoch,
        data: &[u8],
        egress: &mut output::Egress,
        ctrl: &mut control::Pending,
        path: &mut path::State,
        streams: &mut conn::stream::State<'d, B>,
        params: &mut Option<param::Set>,
        local: Initiator,
        pending: &mut conn::Effects<TRACKED>,
        proof: &mut E,
        now: time::Instant,
        identity: J,
        from: F,
    ) -> Result<(), conn::Error>
    where
        B: stream::Recv,
        J: Copy,
        F: Copy,
        E: ingress::events::Sink<J, F>,
    {
        if matches!(self.progress.state, State::Failed) {
            return Err(conn::Error::ProtocolViolation);
        }
        if epoch != self.progress.read {
            self.progress.state = State::Failed;
            return Err(conn::Error::Tls(wire::Tls::Epoch(epoch)));
        }
        if let Err(error) = self.tls.read_hs(data) {
            self.progress.state = State::Failed;
            if matches!(
                error,
                Error::InvalidCertificate(_)
                    | Error::InvalidCertRevocationList(_)
                    | Error::NoCertificatesPresented
                    | Error::UnsupportedNameType
            ) {
                proof.certificate(identity, from, &error);
            }
            return Err(conn::Error::Handshake(wire::Handshake {
                error,
                alert: self.tls.alert(),
            }));
        }
        let change = self.advance()?;
        if change.reject_early {
            pending.insert(conn::Effects::EARLY_DATA_REJECTED);
            pending.project(conn::DeadlineMode::Exact);
            if conn::Epoch::Application
                .bind(&egress.recovery.spaces)
                .largest_acked
                .is_some()
            {
                return Err(conn::Error::ProtocolViolation);
            }
            egress
                .recovery
                .packet_journals
                .requeue::<true, DOMAIN, B>(ctrl, self, streams);
            streams.transmit.reject_early(ctrl)?;
            egress.try_update_timer(&self.keys, streams.local(), now)?;
        }
        if change.done {
            let keys = self.keys.try_pending()?;
            let encoded = self.tls.quic_transport_parameters();
            let accepted_early = self.peer.is_early();
            let remote =
                param::Codec::decode(encoded.ok_or(conn::Error::TransportParameterMismatch)?)?;
            finish::try_check_peer(&remote, path, params.as_ref(), local, accepted_early)?;
            let id = remote.identity();
            let flow = remote.flow();
            let timing = remote.timing();
            keys.activate();
            if matches!(local, Initiator::Client)
                && let Some(token) = id.reset()
            {
                path.peer.set_token(token);
            }
            let mut counts = [flow.bidi_count(), flow.uni_count()];
            let transmit = &mut streams.transmit;
            if accepted_early {
                for (count, previous) in counts.iter_mut().zip(streams.local_initiated.peer_max) {
                    *count = (*count).max(previous);
                }
                transmit.peer.data_credit.raise(flow.initial_data(), ctrl);
            } else {
                transmit.peer.data_credit.replace(flow.initial_data(), ctrl);
            }
            transmit.set_credit(&remote, local, accepted_early, ctrl);
            streams.local_initiated.peer_max = counts;
            egress
                .cc
                .set_peer_max(flow.udp_max())
                .ok_or(conn::Error::TransportParameterMismatch)?;
            egress.recovery.peer_max_ack_delay =
                time::Duration::from_millis(u64::from(timing.ack_ms()));
            let cids = path.local.issue_cids(id.cid_limit());
            *params = Some(remote);
            egress.lifecycle.state = conn::State::Established;
            egress.lifecycle.deadline = None;
            if matches!(local, Initiator::Server) {
                egress.lifecycle.handshake_confirmed = true;
            }
            egress.derived.establish(local, cids);
        }
        if change.keys_changed {
            pending.project(conn::DeadlineMode::Exact);
            egress.try_update_timer(&self.keys, local, now)?;
        }
        Ok(())
    }
}
